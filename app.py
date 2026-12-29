"""Local FastAPI viewer. All requests query a single completed run."""

import json
import os
from pathlib import Path

import duckdb
from deltalake import DeltaTable
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator

from model import predict


class Observation(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    peak_temp_c: float = Field(ge=-40, le=120)
    avg_spread_mv: float = Field(ge=0, le=255)
    energy_kwh: float = Field(ge=0, le=7200)
    min_soc: float = Field(ge=0, le=100)
    max_soc: float = Field(ge=0, le=100)
    stall_minutes: int = Field(ge=0, le=1440, multiple_of=5)

    @model_validator(mode="after")
    def valid_range(self):
        if self.min_soc > self.max_soc:
            raise ValueError("Minimum state of charge exceeds maximum.")
        return self


def current():
    if os.environ.get("FLEET_RUN"):
        return Path(os.environ["FLEET_RUN"]).resolve()
    pointer = Path("build/latest.json")
    if pointer.is_file():
        return Path(json.loads(pointer.read_text())["folder"])
    return None


def create_app(folder):
    api = FastAPI(
        title="FleetPulse",
        version="1.0",
        description="Offline fleet simulation. Times in UTC.",
    )

    def root():
        if folder is None or not (folder / "dashboard.html").is_file():
            raise HTTPException(
                503, "Generate a run with python pipeline.py and restart the API."
            )
        return folder

    def metadata(file):
        return json.loads((root() / file).read_text())

    def query(table, sql, params):
        files = DeltaTable(root() / table).file_uris()
        if not files:
            return []
        with duckdb.connect(config={"threads": 2}) as con:
            con.execute("SET TimeZone='UTC'")
            con.read_parquet(files).create_view("telemetry")
            return con.execute(sql, params).to_arrow_table().to_pylist()

    def valid(vehicle, day=None):
        cfg = metadata("quality.json")
        if not (1 <= vehicle <= cfg["vehicles"]):
            raise HTTPException(404, "Unknown vehicle")
        if day is not None and not (0 <= day < cfg["days"]):
            raise HTTPException(404, "Unknown day")

    @api.get("/", include_in_schema=False)
    def dashboard():
        return FileResponse(root() / "dashboard.html")

    @api.get("/health")
    def status():
        return {
            "synthetic": True,
            "quality": metadata("quality.json"),
            "audit": metadata("audit.json"),
        }

    @api.get("/metrics")
    def metrics():
        return metadata("metrics.json")

    @api.get("/incidents")
    def incidents(
        before_backfill: bool = False,
        vehicle: int | None = None,
        limit: int = Query(100, ge=1, le=1000),
        offset: int = Query(0, ge=0),
    ):
        if vehicle is not None:
            valid(vehicle)
        return query(
            "initial_incidents" if before_backfill else "incidents",
            """SELECT * FROM telemetry WHERE (? IS NULL OR vehicle=?)
                        ORDER BY start_tick,vehicle LIMIT ? OFFSET ?""",
            [vehicle, vehicle, limit, offset],
        )

    @api.get("/resolutions")
    def resolutions(
        limit: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0)
    ):
        return query(
            "resolved",
            "SELECT * FROM telemetry ORDER BY start_tick,vehicle LIMIT ? OFFSET ?",
            [limit, offset],
        )

    @api.get("/vehicles/{vehicle}")
    def history(vehicle: int):
        valid(vehicle)
        with duckdb.connect(config={"threads": 1}) as con:
            rank = (
                con.execute(
                    "SELECT * FROM read_parquet(?) WHERE vehicle=?",
                    [str(root() / "scores.parquet"), vehicle],
                )
                .to_arrow_table()
                .to_pylist()[0]
            )
        return {
            "service_ranking": rank,
            "days": query(
                "daily",
                "SELECT * FROM telemetry WHERE vehicle=? ORDER BY day",
                [vehicle],
            ),
        }

    @api.get("/vehicles/{vehicle}/telemetry")
    def readings(vehicle: int, day: int = Query(ge=0), before_backfill: bool = False):
        valid(vehicle, day)
        return query(
            "silver",
            """SELECT observed_at,tick,soc_pct,kw,temp_c,spread_mv,plugged,requested,
                        batch FROM telemetry WHERE vehicle=? AND day=? AND (batch=1 OR ?)
                        ORDER BY tick""",
            [vehicle, day, not before_backfill],
        )

    @api.post("/score")
    def score(observation: Observation):
        return {
            "synthetic": True,
            "risk_score": predict(root() / "model.json", observation.model_dump()),
        }

    return api


app = create_app(current())
