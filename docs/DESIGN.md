# Data contract and operations

## Transport

`signals/FleetPulse.dbc` defines an original eight-byte, unsigned little-endian message with CAN ID 801. Frame IDs, vehicle IDs, event ticks and arrival batches are transport metadata. The payload contains state of charge, charging power, battery temperature, cell voltage spread, connection status, charge request and an eight-bit rolling counter.

`signals.py` reads the DBC with cantools and applies masks, shifts, scale factors and offsets in NumPy. The counter occupies bits 56–63. Delta stores the payload as a signed 64-bit integer. A bitwise view preserves the sign bit. The tests compare vectorized decoding against cantools and check a maximum counter value of 255.

| Field | Interpretation |
|---|---|
| vehicle | Positive integer. The viewer pads it to five digits. |
| tick | Five-minute interval since 2026-11-01 00:00 UTC, zero-based across days. |
| day | Integer division of tick by 288. |
| batch | 1 means on time. 2 means delayed. |
| counter | tick modulo 256 for this simulated source. |
| kw, soc_pct | Charge power in kilowatts and state of charge in percent. |
| temp_c, spread_mv | Pack temperature in Celsius and cell voltage spread in millivolts. |
| plugged, requested | Physical connection and request for charging power. |

Each vehicle's full trace stays in one shard to preserve event boundaries. A shard targets 500,000 original rows. Each Kafka message contains up to 8,192 frames in Arrow IPC format. The local producer and consumer verify message order, bytes and row equality. All messages use one partition. This experiment measures a bounded replay. It provides no distributed throughput, continuous availability or exactly-once delivery guarantee.

## Data flow

1. Save the received frames to `bronze`. Frames with an unknown ID, impossible state of charge or incorrect rolling counter go into `quarantine`. Validation precedes deduplication so a bad copy cannot displace valid data.
2. Keep the first valid reading per vehicle and tick. The simulator only introduces identical valid duplicates. Conflicting valid payloads would require versioning and a source-specific conflict rule.
3. Compute `initial_incidents` from the first arrival batch. A discontinuity between consecutive event ticks is a signal gap. A stall requires a connected vehicle, an active request, state of charge below 90%, and less than 0.5 kW for at least three consecutive samples.
4. Apply the delayed batch twice, deduplicate again and compare each row with a clean single pass. Write `silver`, `incidents` and `resolved`. Overlapping half-open intervals handle partial overlap between a gap and a stall. A residual gap keeps the result pending. This fixture expects all missing frames to return and fails publication otherwise.
5. Group into `daily` by vehicle and day. Five-minute average charging power contributes kW divided by 12 to kWh. Sum confirmed stall samples and multiply by five for minutes. The fixture keeps charging sessions within one day. A live system would need to allocate cross-midnight intervals across days.
6. Open the active file set from each local Delta transaction log. `sql/checks.sql` recomputes energy and stall minutes in DuckDB and checks coverage, keys and ranges. A difference above 0.001 kWh or any stall-minute mismatch fails the build. `sql/policies.sql` compares each method to simulator truth at the vehicle-day level.
7. Fit the model and create the static viewer. A successful CLI run publishes its staging directory under a new name, then replaces the latest-run pointer. An unsuccessful run leaves the previous pointer intact. This publishing convention applies to a local filesystem.

Each output keeps `quality.json`, `audit.json`, `policies.json`, `metrics.json`, `scores.parquet`, `model.json`, `truth.parquet` and `dashboard.html` next to the seven Delta tables. The example folder holds only compact outputs. No raw fleet archive is required to view the example.

## Model evaluation

A hidden synthetic wear variable evolves over time. It affects temperature, cell imbalance and a noisy next-day service label. Each simulated day starts from a new initial charge. The simulator is deliberately simplified, and predictive performance depends on those assumptions.

The model sees only peak temperature, mean cell spread, charge energy, minimum and maximum state of charge, and stall minutes. Vehicle ID, hidden wear, fault injection flags and future labels are excluded. The model assumes today's backfill is complete before scoring. A live deployment would enforce an availability cutoff.

For the 14-day configuration, days 0–9 supply 25,000 training samples, day 10 creates a gap, days 11–12 provide the 5,000 held-out examples, and day 13 receives scores without labels. The same vehicles can occur in both periods. This tests later dates for a known fleet. Performance on new vehicles would need a separate grouped holdout. The baseline ranks higher observed peak temperature first. Both rankings use the top 10% of the pooled holdout. ROC AUC measures ordering, average precision emphasizes positive cases, and the top-decile count describes a review workload.

## Serving and recovery

The local API selects the latest completed build when it starts. Set `FLEET_RUN` to a complete output directory to pin another run. The server reads the local tables and has no write endpoint. Keep it on loopback. It has no authentication layer.

| Route | Result |
|---|---|
| GET /health | Ingestion counts and audit |
| GET /metrics | Chronological evaluation results |
| GET /incidents | Optional vehicle and before_backfill parameters, with limit and offset |
| GET /resolutions | Original gap intervals and their final outcomes |
| GET /vehicles/1 | Daily facts and most recent service ranking |
| GET /vehicles/1/telemetry?day=0 | Readings for one vehicle and day |
| POST /score | Validated daily inputs and a simulated risk score |

To compare a saved model against an observed day, take the six named fields from a vehicle's service ranking and send them to the scoring endpoint.

```bash
curl -X POST http://127.0.0.1:8000/score \
  -H 'Content-Type: application/json' \
  -d '{"peak_temp_c":42,"avg_spread_mv":43.5,"energy_kwh":39,"min_soc":18,"max_soc":72,"stall_minutes":20}'
```

If the API returns 503, generate a complete run and restart the server. An example HTML snapshot by itself lacks the backing tables. If a run fails an audit, keep the previous successful build, reproduce with the same seed and inspect the first mismatch. Never disable an audit to publish a run.

## Limits of the experiment

The replay has controlled gaps, a fixed cadence, one CAN message type and no packet loss after backfill. It cannot infer the reason for a radio outage, electrical failure or service visit. It detects interior gaps only. Operational use would require handling absent first or last samples, clock drift, schema evolution, deadlines for permanently missing data, duplicates across partitions and vehicle-specific charging curves. The thresholds are illustrative and must never drive a vehicle or a safety decision.
