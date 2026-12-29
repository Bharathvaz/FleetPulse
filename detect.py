"""Event-time rules. A missing frame is unknown, never a zero-power reading."""

import polars as pl

KEY = ["vehicle", "tick"]
DAY = ["vehicle", "day"]


def clean(decoded):
    bad = decoded.filter(pl.col("rejection").is_not_null())
    good = decoded.filter(pl.col("rejection").is_null()).drop("rejection")
    clean_rows = good.unique(subset=KEY, keep="first").sort(KEY)
    return clean_rows, bad, good.height - clean_rows.height


def incidents(rows):
    """Input is sorted by vehicle, tick and unique on that key."""
    context = rows.select(
        "vehicle", "day", "tick", "plugged", "requested", "kw", "soc_pct"
    )
    context = context.with_columns(pl.col("tick").diff().over("vehicle").alias("step"))
    gaps = context.filter(pl.col("step") > 1).select(
        "vehicle",
        "day",
        (pl.col("tick") - pl.col("step") + 1).alias("start_tick"),
        (pl.col("step") - 1).alias("samples"),
        pl.lit("signal_gap").alias("kind"),
    )
    low = (
        context.filter(
            pl.col("plugged")
            & pl.col("requested")
            & (pl.col("kw") < 0.5)
            & (pl.col("soc_pct") < 90)
        )
        .select("vehicle", "day", "tick")
        .with_columns(
            (pl.col("tick").diff().over("vehicle").fill_null(2) != 1).alias("break")
        )
        .with_columns(
            pl.col("break").cast(pl.Int32).cum_sum().over("vehicle").alias("span")
        )
    )
    stops = (
        low.group_by(["vehicle", "span"])
        .agg(
            pl.col("day").first(),
            pl.col("tick").min().alias("start_tick"),
            pl.len().cast(pl.Int32).alias("samples"),
        )
        .filter(pl.col("samples") >= 3)
        .select(
            "vehicle",
            "day",
            "start_tick",
            "samples",
            pl.lit("charge_stall").alias("kind"),
        )
    )
    return pl.concat([gaps, stops], how="vertical_relaxed").sort(
        ["vehicle", "start_tick"]
    )


def summarize(rows, final_events):
    daily = (
        rows.group_by(DAY)
        .agg(
            pl.len().cast(pl.Int32).alias("readings"),
            pl.col("soc_pct").min().alias("min_soc"),
            pl.col("soc_pct").max().alias("max_soc"),
            pl.col("temp_c").max().alias("peak_temp_c"),
            pl.col("spread_mv").mean().alias("avg_spread_mv"),
            (pl.col("kw").sum() / 12).alias("energy_kwh"),
            (pl.col("batch") == 2).sum().alias("late_frames"),
        )
        .join(
            final_events.filter(pl.col("kind") == "charge_stall")
            .group_by(DAY)
            .agg((pl.col("samples").sum() * 5).alias("stall_minutes")),
            on=DAY,
            how="left",
        )
        .with_columns(pl.col("stall_minutes").fill_null(0))
    )
    return daily.sort(DAY)


def transitions(initial, final):
    """Reconcile an initial gap against late data without creating a false alert."""
    old = initial.filter(pl.col("kind") == "signal_gap").select(
        "vehicle", "day", "start_tick", pl.col("samples").alias("gap_ticks")
    )
    key = ["vehicle", "start_tick"]
    # Use half-open intervals. A stall need not start at the first missing tick.
    new = final.select(
        "vehicle", pl.col("start_tick").alias("begin"), "samples", "kind"
    )
    overlap = (
        old.join(new, on="vehicle")
        .filter(
            (pl.col("start_tick") < pl.col("begin") + pl.col("samples"))
            & (pl.col("begin") < pl.col("start_tick") + pl.col("gap_ticks"))
        )
        .group_by(key)
        .agg(
            (pl.col("kind") == "signal_gap").any().alias("incomplete"),
            (pl.col("kind") == "charge_stall").any().alias("stalled"),
        )
    )
    return (
        old.join(overlap, on=key, how="left")
        .with_columns(
            pl.when(pl.col("incomplete"))
            .then(pl.lit("pending"))
            .when(pl.col("stalled"))
            .then(pl.lit("charge_stall"))
            .otherwise(pl.lit("normal_charging"))
            .alias("resolved_as")
        )
        .drop("incomplete", "stalled")
        .sort(key)
    )
