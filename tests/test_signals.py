import polars as pl
import pytest

from detect import clean, incidents, transitions
from signals import PROFILES, Config, decode, encode, generate, message, plan, unpack


@pytest.fixture(scope="module")
def sample():
    config = PROFILES["smoke"]
    return generate(plan(config).head(3), config)


def test_decoding_all_bits(sample):
    raw = sample["payload"].to_numpy()
    assert (raw < 0).any()
    actual = unpack(raw)
    for index, value in enumerate(raw):
        ref = message().decode(int(value).to_bytes(8, "little", signed=True))
        for name, v in ref.items():
            assert actual[name][index] == pytest.approx(v)


def test_encoding_max_counter():
    fields = {
        "Soc": 81.9,
        "Power": 7.88,
        "Spread": 91,
        "Temp": -12,
        "Plugged": 1,
        "Requested": 0,
        "Counter": 255,
    }
    blob = encode({k: [v] for k, v in fields.items()})
    assert int(blob[0]).to_bytes(8, "little") == message().encode(fields)


def test_invalid_bits_rejected():
    with pytest.raises(ValueError, match="Soc"):
        encode({"Soc": [-1]})


@pytest.mark.parametrize("vehicles,days", [(0, 7), (10, 3), (10000, 90), (-2, 8)])
def test_reject_unbounded_runs(vehicles, days):
    with pytest.raises(ValueError):
        Config(vehicles, days)


def test_invalid_before_dedup(sample):
    correct, bad, count = clean(decode(sample.reverse()))
    assert count == 9 and bad.height == 2 and correct.height == 864
    assert bad["rejection"].unique().to_list() == ["invalid_soc"]
    assert correct["soc_pct"].max() <= 100


def test_counter_and_id(sample):
    # Tick zero also has an injected invalid SoC. Isolate a single counter fault.
    row = sample.filter(pl.col("tick") == 1).head(1)
    wrong = row.with_columns((pl.col("tick") + 1).alias("tick"))
    unknown = row.with_columns((pl.col("frame") + 1).alias("frame"))
    assert decode(wrong)["rejection"][0] == "bad_counter"
    assert decode(unknown)["rejection"][0] == "unknown_frame"


def fixture(ticks, power=0.0, soc=65.0, request=True, plug=True, vehicle=1):
    n = len(ticks)
    return pl.DataFrame(
        {
            "vehicle": [vehicle] * n,
            "tick": ticks,
            "day": [0] * n,
            "plugged": [plug] * n,
            "requested": [request] * n,
            "kw": [power] * n,
            "soc_pct": [soc] * n,
        }
    )


@pytest.mark.parametrize(
    "opts", [{"request": False}, {"plug": False}, {"power": 0.5}, {"soc": 90.0}]
)
def test_normal_conditions_are_excluded(opts):
    assert incidents(fixture([0, 1, 2, 3], **opts)).is_empty()


def test_contiguity_and_vehicle_boundaries():
    df = pl.concat([fixture([0, 1, 3, 4]), fixture([5, 6], vehicle=2)])
    found = incidents(df)
    assert found["kind"].to_list() == ["signal_gap"]
    assert found["samples"].to_list() == [1]


def test_exact_threshold():
    result = incidents(fixture([3, 4, 5], power=0.49))
    assert result.select("start_tick", "samples", "kind").row(0) == (
        3,
        3,
        "charge_stall",
    )


def test_gap_intersects_partial_stall():
    gap = incidents(fixture([0, 5], power=6.0))
    recovered = incidents(
        pl.concat(
            [fixture([0, 1], power=6.0), fixture([2, 3, 4]), fixture([5], power=6.0)]
        )
    )
    assert transitions(gap, recovered)["resolved_as"][0] == "charge_stall"


def test_only_partial_backfill_remains_pending():
    gap = incidents(fixture([0, 5], power=6.0))
    partial = incidents(fixture([0, 1, 5], power=6.0))
    assert transitions(gap, partial)["resolved_as"][0] == "pending"


def test_first_arrivals_and_recovered_stalls(sample):
    records, _, _ = clean(decode(sample))
    early = incidents(records.filter(pl.col("batch") == 1))
    assert early["kind"][0] == "signal_gap"
    assert transitions(early, incidents(records))["resolved_as"][0] == "charge_stall"
