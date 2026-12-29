# FleetPulse

**Did charging stop, or did the vehicle stop sending data?**

*Originally built in April 2026. Updated and re-run in December 2026. The simulated period is November 2026.*

A delivery fleet sees a 20-minute hole in a charging trace. A dispatcher has to decide whether to intervene. FleetPulse keeps the interval open, replays delayed telemetry and compares three decision rules against a simulation with known outcomes. A separate model ranks vehicles for next-day service review.

[Open the offline demo](example/dashboard.html) after downloading and extracting this project. No installation is required to explore the saved run. Open **example/dashboard.html**, select **After backfill**, then pick the next vehicle and try again. The dashboard template at the root is used by the build.

[Data contract and operations](docs/DESIGN.md) · [Measured run](example/quality.json) · [SQL audit](example/audit.json) · [Evaluation](example/metrics.json)

## Measured local replay

The supplied example used 2,500 simulated EVs, 14 days, one reading every five minutes and a single Apache Kafka 4.1.2 broker. The DBC and service labels are synthetic. This project was developed with AI assistance and has no affiliation with an automaker.

| Check | Observed result |
|---|---:|
| Raw frames across 1,250 Arrow messages | 10,200,960 |
| Quarantined frames with invalid state of charge | 20,160 |
| Extra copies of valid frames | 100,800 |
| Unique vehicle and time keys | 10,080,000 |
| Delayed readings already counted in the unique total | 20,000 |
| Vehicle-days checked in DuckDB | 35,000 |
| Differences after replaying the late batch twice | 0 |
| Daily energy or stall-time mismatches | 0 |

### What happens when a signal disappears?

| Decision rule | Stalls detected | False alarms | Missed stalls |
|---|---:|---:|---:|
| Treat missing power as zero while the previous charge request is active | 3,727 | 4,000 | 0 |
| Ignore missing readings | 2,727 | 0 | 1,000 |
| Wait for late data and evaluate again | 3,727 | 0 | 0 |

The final policy gives up immediacy. In this controlled fixture every missing reading eventually arrives and every injected stall meets the rule. These results measure deterministic replay behavior. They provide no estimate of real-world fault detection accuracy. See [the policy query](sql/policies.sql) and [the measured counts](example/policies.json).

### Next-day service ranking

On 5,000 later vehicle-days with 805 positive labels, XGBoost scored **0.830 ROC AUC** and **0.507 average precision**. The peak-temperature baseline scored **0.774** and **0.385** respectively. The highest-ranked 500 contained 282 simulated service cases with XGBoost and 224 using temperature alone. Both policies use the same offline review budget. Scores have no diagnostic use.

## Run locally

Use Python 3.12. The following commands start in the extracted FleetPulse directory. On macOS, an XGBoost import error mentioning libomp can be addressed with `brew install libomp`.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pytest -q
python pipeline.py --profile smoke
python -m uvicorn app:app --host 127.0.0.1 --port 8000
```

Open [the dashboard](http://127.0.0.1:8000/) or [interactive API documentation](http://127.0.0.1:8000/docs). Stop the server with Ctrl+C. The default transport is the librdkafka test broker so a quick run needs no Java or cluster. Each run creates a new folder. The latest successful location is saved in `build/latest.json`. Restart the API after generating another run.

| Profile | Vehicles | Days | Unique readings |
|---|---:|---:|---:|
| smoke | 50 | 7 | 100,800 |
| demo, the default | 500 | 7 | 1,008,000 |
| scale | 2,500 | 14 | 10,080,000 |

### Reproduce the Apache Kafka run

Install a Java runtime and extract the [Apache Kafka 4.1.2 binary distribution](https://archive.apache.org/dist/kafka/4.1.2/) separately. Point the variable to the extracted directory containing `libs`. The launcher starts a temporary single-node KRaft server on loopback, uses one fresh topic, and shuts it down after the replay. This mode needs no Docker or cloud account.

```bash
export FLEET_KAFKA_HOME="$HOME/Downloads/kafka_2.13-4.1.2"
python pipeline.py --profile scale --output build/scale
unset FLEET_KAFKA_HOME
python -m uvicorn app:app --host 127.0.0.1
```

Choose a fresh output name for another attempt. The reference run used about 214 MiB of output storage. Allow extra room for packages, working files and broker logs. For a local broker you already run, set `FLEET_BROKER=127.0.0.1:9092` instead. That mode creates a fresh local topic with a one-hour record retention policy. It leaves the topic in place.

## Follow one vehicle

Run these from a second terminal while the API is serving the latest build.

```bash
curl 'http://127.0.0.1:8000/health'
curl 'http://127.0.0.1:8000/incidents?vehicle=1&before_backfill=true'
curl 'http://127.0.0.1:8000/incidents?vehicle=1'
curl 'http://127.0.0.1:8000/vehicles/1/telemetry?day=0'
curl 'http://127.0.0.1:8000/vehicles/1'
curl 'http://127.0.0.1:8000/metrics'
```

## Architecture

```mermaid
flowchart TD
    S[Synthetic DBC frames] --> K[Kafka Arrow batches]
    K --> B[Raw Delta table]
    K --> P[Polars decode and validate]
    P --> Q[Quarantine]
    P --> E[Event time replay]
    E --> D[Delta readings and daily facts]
    D --> A[DuckDB audit and policy comparison]
    D --> M[XGBoost evaluation]
    A --> U[Offline dashboard]
    M --> U
    D --> F[Local FastAPI]
    M --> F
```

## Change the experiment

```bash
python pipeline.py --vehicles 750 --days 21 --seed 91
```

The generator allows 10–10,000 vehicles, 7–90 days and at most 30 million unique readings per run. These are input guards. The largest verified run in this package is the scale profile. Small cohorts can have too few positive labels for a meaningful comparison. Start with the smoke profile and inspect the logs before increasing volume.

All inputs are generated locally. There is no vehicle interface, private dataset, API key or external telemetry service. The example contains derived results and a self-contained viewer. The larger Delta tables are reproducible and excluded from the distribution.
