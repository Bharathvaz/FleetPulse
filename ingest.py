import json
import time
from dataclasses import asdict
from pathlib import Path

import polars as pl
from deltalake import write_deltalake

from broker import open_replay
from detect import DAY, KEY, clean, incidents, summarize, transitions
from signals import TICKS, decode, generate, plan


def require(test, msg):
    if not test:
        raise ValueError(msg)


def save_table(out, name, df, initial):
    if not len(df) and not initial:
        return
    write_deltalake(
        out / name, df.to_arrow(), mode="overwrite" if initial else "append"
    )


def build(cfg, out):
    out = Path(out).resolve()
    out.mkdir(exist_ok=True, parents=True)
    if any(out.iterdir()):
        raise FileExistsError(f"Choose a new output directory. {out} is not empty.")
    started = time.monotonic()
    truth = plan(cfg)
    truth.write_parquet(out / "truth.parquet")
    totals = {
        "raw": 0,
        "duplicates": 0,
        "rejected": 0,
        "unique": 0,
        "late": 0,
        "gaps": 0,
        "stalls": 0,
        "restored_normal": 0,
        "restored_stall": 0,
        "replay_differences": 0,
    }
    per = max(1, 500000 // (TICKS * cfg.days))
    with open_replay() as broker:
        for low in range(1, cfg.vehicles + 1, per):
            start = low == 1
            block = truth.filter(pl.col("vehicle").is_between(low, low + per - 1))
            source = generate(block, cfg)
            received = pl.from_arrow(broker.readings(source.to_arrow()))
            require(source.equals(received), "Kafka round-trip mismatch")
            save_table(out, "bronze", received, start)
            incoming = decode(received)
            latest, bad, duplicates = clean(incoming)
            initial = latest.filter(pl.col("batch") == 1)
            late = latest.filter(pl.col("batch") == 2)
            before = incidents(initial)
            # Apply the arrival batch twice, independently of the full reference.
            replayed = (
                pl.concat([initial, late, late])
                .unique(subset=KEY, keep="last")
                .sort(KEY)
            )
            require(replayed.equals(latest), "Replay changed a canonical reading")
            after = incidents(replayed)
            fixed = transitions(before, after)
            daily = summarize(replayed, after)
            require(
                daily.height == block.height and daily["readings"].min() == TICKS,
                "Coverage mismatch",
            )
            require(
                after.filter(pl.col("kind") == "signal_gap").height == 0,
                "Unresolved gap",
            )
            require(
                block.filter(pl.col("stall"))
                .select(DAY)
                .equals(after.select(DAY).sort(DAY)),
                "Detected event keys differ from the injected stalls",
            )
            require(
                block.filter(pl.col("gap"))
                .select(DAY)
                .equals(fixed.select(DAY).sort(DAY)),
                "Detected gap keys differ from the fixture",
            )
            for name, frame in (
                ("silver", latest),
                ("quarantine", bad),
                ("initial_incidents", before),
                ("incidents", after),
                ("resolved", fixed),
                ("daily", daily),
            ):
                save_table(out, name, frame, start)
            totals["raw"] += len(source)
            totals["rejected"] += len(bad)
            totals["unique"] += len(latest)
            totals["duplicates"] += duplicates
            totals["late"] += len(late)
            totals["stalls"] += len(after)
            totals["gaps"] += len(fixed)
            totals["restored_normal"] += len(
                fixed.filter(pl.col("resolved_as") == "normal_charging")
            )
            totals["restored_stall"] += len(
                fixed.filter(pl.col("resolved_as") == "charge_stall")
            )
            print(
                f"Vehicles {low}–{min(low + per - 1, cfg.vehicles)}: {totals['raw']:,} frames received",
                flush=True,
            )
        totals["transport"] = broker.stats
    require(
        totals["raw"] == totals["duplicates"] + totals["rejected"] + totals["unique"],
        "Lost frames",
    )
    require(
        totals["unique"] == TICKS * cfg.days * cfg.vehicles,
        "Unexpected valid row count",
    )
    totals.update(asdict(cfg))
    totals["stage_seconds"] = round(time.monotonic() - started, 2)
    (out / "quality.json").write_text(json.dumps(totals, indent=2))
    print(json.dumps(totals, indent=2), flush=True)
