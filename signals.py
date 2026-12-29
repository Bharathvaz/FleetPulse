"""Synthetic fleet fixtures and a vectorized DBC decoder. No vehicle interface is used."""

from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

import cantools
import numpy as np
import polars as pl

TICKS = 288
STEP_SECONDS = 300
FRAME = 801
START = 1793491200  # 2026-11-01T00:00:00Z


@dataclass(frozen=True)
class Config:
    vehicles: int = 500
    days: int = 7
    seed: int = 226

    def __post_init__(self):
        if not (10 <= self.vehicles <= 10000 and 7 <= self.days <= 90):
            raise ValueError("Choose 10–10,000 vehicles and 7–90 days.")
        if self.vehicles * self.days * TICKS > 30000000:
            raise ValueError(
                "For this single-machine demo, stay below 30 million readings."
            )


PROFILES = {"smoke": Config(50, 7), "demo": Config(), "scale": Config(2500, 14)}


@lru_cache
def message():
    dbc = Path(__file__).parent / "signals" / "FleetPulse.dbc"
    return cantools.database.load_file(dbc).get_message_by_frame_id(FRAME)


def unpack(payload):
    """Use the DBC bit layout, scales and offsets for every unsigned little-endian signal."""
    raw = np.asarray(payload, dtype=np.uint64)
    result = {}
    for field in message().signals:
        if field.is_signed or field.byte_order != "little_endian":
            raise ValueError(f"Unsupported DBC encoding for {field.name}")
        value = (raw >> field.start) & ((1 << field.length) - 1)
        result[field.name] = value.astype(np.float64) * field.scale + field.offset
    return result


def encode(fields):
    payload = np.zeros(len(fields["Soc"]), dtype=np.uint64)
    for field in message().signals:
        scaled = np.rint(
            (np.asarray(fields[field.name], dtype=float) - field.offset) / field.scale
        )
        if (scaled < 0).any() or (scaled >= 2**field.length).any():
            raise ValueError(f"{field.name} does not fit the synthetic CAN message.")
        payload |= scaled.astype(np.uint64) << field.start
    return payload


def plan(cfg):
    """Correlated hidden wear produces noisy measurements and next-day service labels."""
    rng = np.random.default_rng(cfg.seed)
    n = cfg.vehicles
    hidden = rng.normal(size=n)
    rows = []
    for d in range(cfg.days):
        hidden = 0.78 * hidden + 0.63 * rng.normal(size=n)
        usage = rng.normal(size=n)
        temp = 31 + 2.7 * hidden + 2 * usage + rng.normal(scale=2.3, size=n)
        spread = np.maximum(4, 31 + 8 * hidden + rng.normal(scale=4.4, size=n))
        p = 1 / (1 + np.exp(-(-2.65 + 1.8 * hidden + 0.42 * usage)))
        service = rng.binomial(1, p)
        for i in range(n):
            idx = d * n + i
            gap = idx % 7 == 0
            stall = idx % 5 == 0 if gap else idx % 11 == 0
            rows.append(
                (
                    i + 1,
                    d,
                    int(rng.integers(10, 44)),
                    float(rng.uniform(18, 39)),
                    float(temp[i]),
                    float(spread[i]),
                    bool(gap),
                    bool(stall),
                    int(service[i]) if d < cfg.days - 1 else None,
                )
            )
    return pl.DataFrame(
        rows,
        orient="row",
        schema={
            "vehicle": pl.Int32,
            "day": pl.Int16,
            "begin": pl.Int16,
            "initial": pl.Float32,
            "thermal": pl.Float32,
            "imbalance": pl.Float32,
            "gap": pl.Boolean,
            "stall": pl.Boolean,
            "service_next_day": pl.Int8,
        },
    ).sort(["vehicle", "day"])


def generate(shard, cfg):
    """Generate one bounded shard. Ticks are event time, batch 2 is delayed delivery."""
    n = shard.height
    rng = np.random.default_rng(cfg.seed + int(shard["vehicle"][0]))

    def repeat(key):
        return np.repeat(shard[key].to_numpy(), TICKS)

    ticks = np.tile(np.arange(TICKS, dtype=np.int16), n)
    vehicle = repeat("vehicle")
    tick = repeat("day").astype(np.int32) * TICKS + ticks
    age = ticks - repeat("begin")
    plugged = (age >= 0) & (age < 65)
    requested = plugged & (age < 60)
    stall = repeat("stall") & (age >= 32) & (age < 36)
    delayed = repeat("gap") & (age >= 32) & (age < 36)
    power = np.where(requested & ~stall, 7.8 + rng.normal(0, 0.35, len(ticks)), 0)
    gain = np.cumsum(power.reshape(n, TICKS) / 12 / 75 * 100, axis=1).ravel()
    soc = np.clip(repeat("initial") + gain - np.maximum(0, age - 65) * 0.23, 3, 98)
    temp = np.clip(
        repeat("thermal") + power * 0.65 + rng.normal(0, 1.15, len(ticks)), 0, 95
    )
    spread = np.clip(repeat("imbalance") + rng.normal(0, 2, len(ticks)), 1, 200)
    payload = encode(
        {
            "Soc": soc,
            "Power": power,
            "Temp": temp,
            "Spread": spread,
            "Plugged": plugged,
            "Requested": requested,
            "Counter": tick % 256,
        }
    )
    total = len(ticks)
    global_idx = (vehicle - 1) * cfg.days * TICKS + tick
    copies = np.where(global_idx % 100 == 0)[0]
    invalid = np.where(global_idx % 500 == 0)[0]
    faulted = (payload[invalid] & np.uint64(0xFFFFFFFFFFFF0000)) | np.uint64(1170)
    idx = np.concatenate((np.arange(total), copies, invalid))
    batches = np.where(delayed, 2, 1).astype(np.uint8)
    table = pl.DataFrame(
        {
            "vehicle": vehicle[idx],
            "tick": tick[idx],
            "frame": np.full(len(idx), FRAME, dtype=np.int16),
            "batch": batches[idx].astype(np.int16),
            # Delta Lake has a signed BIGINT. A bitwise view preserves all 64 bits.
            "payload": np.concatenate((payload, payload[copies], faulted)).view(
                np.int64
            ),
        }
    )
    return table.sort(["batch", "tick", "vehicle"])


def decode(frames):
    signals = unpack(frames["payload"].to_numpy())
    names = {
        "Soc": "soc_pct",
        "Power": "kw",
        "Spread": "spread_mv",
        "Temp": "temp_c",
        "Counter": "counter",
        "Plugged": "plugged",
        "Requested": "requested",
    }
    return frames.with_columns(
        [
            pl.Series(names[k], v).cast(
                pl.Boolean
                if k in ("Plugged", "Requested")
                else pl.Int16
                if k == "Counter"
                else pl.Float32
            )
            for k, v in signals.items()
        ]
    ).with_columns(
        pl.when(pl.col("frame") != FRAME)
        .then(pl.lit("unknown_frame"))
        .when(pl.col("soc_pct") > 100)
        .then(pl.lit("invalid_soc"))
        .when(pl.col("counter") != pl.col("tick") % 256)
        .then(pl.lit("bad_counter"))
        .otherwise(pl.lit(None, dtype=pl.String))
        .alias("rejection"),
        (pl.col("tick") // TICKS).cast(pl.Int16).alias("day"),
        ((pl.col("tick").cast(pl.Int64) * STEP_SECONDS + START) * 1000000)
        .cast(pl.Datetime("us", "UTC"))
        .alias("observed_at"),
    )
