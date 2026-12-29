"""Kafka transports for the bounded telemetry replay. All listeners stay on loopback."""

import os
import socket
import subprocess
import tempfile
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

import pyarrow as pa
from confluent_kafka import OFFSET_BEGINNING, Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextmanager
def local_kraft(home):
    """Start a private one-node Apache Kafka 4.x broker and stop it after the run."""
    jars = Path(home).expanduser().resolve() / "libs"
    if not list(jars.glob("kafka_2.13-4*.jar")):
        raise ValueError(
            "Set FLEET_KAFKA_HOME to an extracted Apache Kafka 4.x binary release."
        )
    with tempfile.TemporaryDirectory(prefix="ev-kraft-") as temp:
        folder = Path(temp)
        client = port()
        control = port()
        while control == client:
            control = port()
        server = f"127.0.0.1:{client}"
        cfg = folder / "server.properties"
        cfg.write_text(f"""node.id=1
process.roles=broker,controller
controller.quorum.bootstrap.servers=127.0.0.1:{control}
listeners=PLAINTEXT://{server},CONTROLLER://127.0.0.1:{control}
advertised.listeners=PLAINTEXT://{server}
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs={folder}/data
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
num.partitions=1
auto.create.topics.enable=false
""")
        args = ["java", "-Xms128m", "-Xmx512m", "-cp", str(jars / "*")]
        storage = [*args, "kafka.tools.StorageTool"]
        cluster = (
            subprocess.check_output(
                [*storage, "random-uuid"], cwd=temp, text=True, timeout=60
            )
            .strip()
            .splitlines()[-1]
        )
        subprocess.run(
            [*storage, "format", "--standalone", "-t", cluster, "-c", str(cfg)],
            cwd=temp,
            check=True,
            timeout=60,
        )
        log = folder / "log.txt"
        with log.open("w") as sink:
            proc = subprocess.Popen(
                [*args, "kafka.Kafka", str(cfg)],
                cwd=temp,
                stdout=sink,
                stderr=subprocess.STDOUT,
            )
            try:
                for _ in range(240):
                    if proc.poll() is not None:
                        raise RuntimeError(
                            "Broker stopped during startup. " + log.read_text()[-1400:]
                        )
                    try:
                        with socket.create_connection(
                            ("127.0.0.1", client), timeout=0.25
                        ):
                            break
                    except OSError:
                        time.sleep(0.25)
                else:
                    raise TimeoutError(
                        "Kafka startup timed out. " + log.read_text()[-1400:]
                    )
                yield server
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=20)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()


class Replay:
    def __init__(self, endpoint, mock=False):
        producer_opts = {"log_level": 0, "message.timeout.ms": 30000, "linger.ms": 5}
        if mock:
            self.producer = Producer({**producer_opts, "test.mock.num.brokers": 1})
            meta = next(iter(self.producer.list_topics(timeout=15).brokers.values()))
            endpoint = f"{meta.host}:{meta.port}"
        else:
            self.producer = Producer(
                {
                    **producer_opts,
                    "bootstrap.servers": endpoint,
                    "enable.idempotence": True,
                    "acks": "all",
                }
            )
        self.broker = endpoint
        self.mock = mock
        self.stats = {"mode": "librdkafka test broker" if mock else "Apache Kafka"}
        self.run_id = uuid.uuid4().hex[:12]

        self.consumer = None
        self.topic = "fleetpulse-" + self.run_id
        self.offset = 0

    def start(self):
        if not self.mock:
            admin = AdminClient({"bootstrap.servers": self.broker})
            spec = NewTopic(
                self.topic,
                num_partitions=1,
                replication_factor=1,
                config={"retention.ms": "3600000"},
            )
            admin.create_topics([spec], operation_timeout=30)[self.topic].result(
                timeout=40
            )
        self.consumer = Consumer(
            {
                "bootstrap.servers": self.broker,
                "group.id": self.run_id,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "log_level": 0,
            }
        )

    def readings(self, source):
        """Transfer bounded Arrow batches. A retry can never silently change row order."""
        if self.consumer is None:
            self.start()
        packets = []
        for batch in source.combine_chunks().to_batches(max_chunksize=8192):
            out = pa.BufferOutputStream()
            with pa.ipc.new_stream(out, batch.schema) as writer:
                writer.write_batch(batch)
            packets.append(out.getvalue().to_pybytes())
        # The librdkafka test broker keeps only about 5 MB per partition, so read as we send.
        got = []
        for low in range(0, len(packets), 16):
            got += self._transfer(packets[low : low + 16])
        self.stats["messages"] = self.offset
        self.stats["bytes"] = self.stats.get("bytes", 0) + sum(map(len, packets))
        self.stats["rows"] = self.stats.get("rows", 0) + len(source)
        return pa.concat_tables(got)

    def _transfer(self, packets):
        failures = []

        def report(err, _):
            if err is not None:
                failures.append(str(err))

        for i, packet in enumerate(packets):
            self.producer.produce(
                self.topic,
                key=str(i + self.offset),
                value=packet,
                partition=0,
                on_delivery=report,
            )
            self.producer.poll(0)
        if self.producer.flush(45) or failures:
            raise RuntimeError("Kafka delivery failed " + str(failures[:1]))
        if self.offset == 0:
            self.consumer.assign([TopicPartition(self.topic, 0, OFFSET_BEGINNING)])
        got = []
        deadline = time.monotonic() + 60
        while len(got) < len(packets) and time.monotonic() < deadline:
            msg = self.consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(str(msg.error()))
            if int(msg.key()) != self.offset or msg.value() != packets[len(got)]:
                raise ValueError("A Kafka packet was changed, skipped or reordered")
            got.append(pa.ipc.open_stream(msg.value()).read_all())
            self.offset += 1
        if len(got) != len(packets):
            raise TimeoutError(f"Received {len(got)} of {len(packets)} packets")
        return got

    def close(self):
        if self.consumer is not None:
            self.consumer.close()


@contextmanager
def open_replay():
    home = os.getenv("FLEET_KAFKA_HOME")
    server = os.getenv("FLEET_BROKER")
    if home and server:
        raise ValueError("Select one Kafka mode at a time.")
    if server:
        host, sep, num = server.partition(":")
        if host not in ("127.0.0.1", "localhost") or not sep or not num.isdigit():
            raise ValueError("Use a local demonstration broker only.")
    from contextlib import nullcontext

    with local_kraft(home) if home else nullcontext(server) as endpoint:
        bus = Replay(endpoint, mock=not endpoint)
        try:
            yield bus
        finally:
            bus.close()
