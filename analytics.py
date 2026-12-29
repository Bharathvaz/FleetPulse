"""Verify the lake using SQL and build the portable investigation view."""

import json
from pathlib import Path

import duckdb
from deltalake import DeltaTable

from model import fit

ROOT = Path(__file__).resolve().parent
TABLES = (
    "bronze",
    "silver",
    "daily",
    "quarantine",
    "incidents",
    "initial_incidents",
    "resolved",
)


def lake(folder):
    con = duckdb.connect(config={"threads": 2, "memory_limit": "1500MB"})
    con.execute("SET TimeZone='UTC'")
    for name in TABLES:
        snapshot = DeltaTable(Path(folder) / name)
        paths = snapshot.file_uris()
        if paths:
            con.read_parquet(paths).create_view(name)
        else:
            con.register(name, snapshot.to_pyarrow_table())
    return con


def run_sql(con, name):
    return con.execute((ROOT / "sql" / name).read_text())


def audit(con, q):
    row = run_sql(con, "checks.sql")
    actual = dict(zip([c[0] for c in row.description], row.fetchone()))
    expected = {
        "raw": q["raw"],
        "rejected": q["rejected"],
        "pending": 0,
        "vehicle_days": q["vehicles"] * q["days"],
        "accepted": q["unique"],
        "duplicate_keys": 0,
        "late": q["late"],
        "invalid_values": 0,
        "coverage_errors": 0,
        "aggregate_mismatches": 0,
    }
    if actual != expected:
        raise ValueError(
            f"Independent SQL audit failed. Observed {actual}, expected {expected}"
        )
    return actual


def examples(con):
    by_key = {}
    for v, day, result, start, length, tick, clock, kw, soc, late, temp in run_sql(
        con, "examples.sql"
    ).fetchall():
        e = by_key.setdefault(
            (v, start),
            {
                "vehicle": v,
                "day": day,
                "label": result,
                "start": start,
                "samples": length,
                "points": [],
            },
        )
        e["points"].append(
            {
                "tick": tick,
                "clock": clock,
                "kw": kw,
                "soc": soc,
                "late": late,
                "temp": temp,
            }
        )
    return list(by_key.values())


def analyze(folder):
    folder = Path(folder)
    quality = json.loads((folder / "quality.json").read_text())
    with lake(folder) as con:
        checks = audit(con, quality)
        snapshots = examples(con)
        con.read_parquet(str(folder / "truth.parquet")).create_view("labels")
        comparison = run_sql(con, "policies.sql").to_arrow_table().to_pylist()
        policies = {row.pop("policy"): row for row in comparison}
        if (
            policies["after_replay"]["false_negative"]
            or policies["after_replay"]["false_positive"]
        ):
            raise ValueError("Completed replay disagrees with fixture labels.")
        # Project just the target. Hidden simulator variables never enter the model.
        data = con.execute("""SELECT d.*,l.service_next_day FROM daily d JOIN labels l
            USING(vehicle,day) ORDER BY day,vehicle""").df()
    result, scores = fit(data, quality, folder)
    payload = {
        "policies": policies,
        "quality": quality,
        "audit": checks,
        "metrics": result,
        "examples": snapshots,
        "scores": json.loads(scores.to_json(orient="records", double_precision=5)),
    }
    (folder / "audit.json").write_text(json.dumps(checks, indent=2))
    (folder / "policies.json").write_text(json.dumps(policies, indent=2))
    template = (ROOT / "dashboard.html").read_text()
    inline = json.dumps(payload, separators=(",", ":"), allow_nan=False).replace(
        "<", r"\u003c"
    )
    (folder / "dashboard.html").write_text(template.replace("/*DATA*/null", inline))
    print(json.dumps({"checks": checks, "model": result}, indent=2))
    return payload
