import json
import os

import numpy as np
import pandas as pd
import pytest
from deltalake import DeltaTable
from fastapi.testclient import TestClient

from analytics import audit, lake
from app import create_app
from broker import open_replay
from model import FEATURES, LABEL, split
from pipeline import publish
from signals import PROFILES


@pytest.fixture(scope="module")
def folder(tmp_path_factory):
    return publish(PROFILES["smoke"], tmp_path_factory.mktemp("publish") / "run")


@pytest.fixture(scope="module")
def api(folder):
    with TestClient(create_app(folder)) as client:
        yield client


def test_no_overwrite(folder):
    with pytest.raises(FileExistsError):
        publish(PROFILES["smoke"], folder)


def test_decision_costs(folder):
    scores = json.loads((folder / "policies.json").read_text())
    assert scores["assume_zero"]["false_positive"] == 40
    assert scores["ignore_gaps"]["false_negative"] == 10
    assert scores["after_replay"]["true_positive"] == 37
    assert scores["after_replay"]["false_positive"] == 0
    assert scores["after_replay"]["false_negative"] == 0


def test_bad_endpoint(monkeypatch):
    monkeypatch.delenv("FLEET_KAFKA_HOME", raising=False)
    monkeypatch.setenv("FLEET_BROKER", "unrecognized.invalid:9092")
    with pytest.raises(ValueError), open_replay():
        pass


def test_missing_run():
    with TestClient(create_app(None)) as client:
        assert client.get("/health").status_code == 503


def test_kafka_and_lake(folder, api):
    status = api.get("/health").json()
    q = status["quality"]
    assert q["raw"] == 102010 and q["unique"] == 100800
    assert (
        q["raw"]
        == q["transport"]["rows"]
        == q["duplicates"] + q["rejected"] + q["unique"]
    )
    assert q["restored_normal"] == 40 and q["restored_stall"] == 10
    assert q["late"] == 200 and q["replay_differences"] == 0
    assert status["audit"]["aggregate_mismatches"] == 0
    assert len(DeltaTable(folder / "silver").file_uris()) >= 1
    if os.getenv("FLEET_KAFKA_HOME"):
        assert q["transport"]["mode"] == "Apache Kafka"


def test_audit_catches_changed_energy(folder):
    q = json.loads((folder / "quality.json").read_text())
    with lake(folder) as con:
        con.execute(
            "CREATE TABLE broken AS SELECT * REPLACE (energy_kwh+2 AS energy_kwh) FROM daily"
        )
        con.execute("CREATE OR REPLACE VIEW daily AS SELECT * FROM broken")
        with pytest.raises(ValueError, match="audit failed"):
            audit(con, q)


def test_html_standalone(api):
    response = api.get("/")
    assert "text/html" in response.headers["Content-Type"]
    assert "/*DATA*/null" not in response.text
    assert "Charging reliability" in response.text and '"raw":102010' in response.text


def test_gap_replay_via_api(api):
    before = api.get("/vehicles/1/telemetry?day=0&before_backfill=true").json()
    after = api.get("/vehicles/1/telemetry?day=0").json()
    assert len(before) == 284 and len(after) == 288
    assert [r["kw"] for r in after if r["batch"] == 2] == [0] * 4
    initial = api.get("/incidents?vehicle=1&before_backfill=true").json()
    final = api.get("/incidents?vehicle=1").json()
    assert initial[0]["kind"] == "signal_gap" and final[0]["kind"] == "charge_stall"
    assert len(api.get("/resolutions?limit=12&offset=3").json()) == 12


@pytest.mark.parametrize(
    "path,code",
    [
        ("/vehicles/9999", 404),
        ("/incidents?limit=99999", 422),
        ("/vehicles/1/telemetry?day=7", 404),
        ("/vehicles/1/telemetry?day=-1", 422),
        ("/vehicles/1/telemetry", 422),
    ],
)
def test_input_errors(api, path, code):
    assert api.get(path).status_code == code


def test_scoring_consistency(api):
    vehicle = api.get("/vehicles/17").json()
    assert len(vehicle["days"]) == 7
    rank = vehicle["service_ranking"]
    fields = {name: rank[name] for name in FEATURES}
    assert api.post("/score", json=fields).json()["risk_score"] == pytest.approx(
        rank["risk_score"]
    )
    for bad in [
        {"min_soc": 90, "max_soc": 10},
        {"hidden": 0.8},
        {"stall_minutes": 11},
        {"avg_spread_mv": -1},
    ]:
        assert api.post("/score", json={**fields, **bad}).status_code == 422


def test_chronological_holdout(api):
    scores = api.get("/metrics").json()
    assert scores["train_last_day"] + 2 == scores["test_first_day"]
    assert set(scores["features"]).isdisjoint(
        {"vehicle", "day", "gap", "stall", "imbalance", "thermal", LABEL}
    )
    assert scores["positive_labels"] > 0 and scores["test_rows"] == 100
    demo = pd.DataFrame({"day": range(7), LABEL: [1, 0, 0, 0, 1, 1, np.nan]})
    train, test, current = split(demo, 7)
    assert (
        list(train.day) == [0, 1, 2]
        and list(test.day) == [4, 5]
        and list(current.day) == [6]
    )
