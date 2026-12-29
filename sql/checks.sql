-- DuckDB views point to the files in each active Delta snapshot.
-- Compute a second set of daily aggregates without using the original Polars code.
WITH readings AS (
    SELECT vehicle, day, count(*) AS n, count(DISTINCT tick) AS keys,
           min(tick) AS first_tick, max(tick) AS last_tick,
           sum(kw::DOUBLE) / 12 AS energy,
           count(*) FILTER (WHERE batch=2) AS delayed,
           count(*) FILTER (WHERE soc_pct NOT BETWEEN 0 AND 100
                         OR counter != tick % 256 OR kw < 0
                         OR vehicle IS NULL OR tick IS NULL OR kw IS NULL) AS corrupt
    FROM silver GROUP BY vehicle, day
), stalls AS (
    SELECT vehicle, day, sum(samples)*5 AS minutes
    FROM incidents WHERE kind='charge_stall' GROUP BY vehicle,day
), audit AS (
    SELECT r.*, d.readings, d.energy_kwh, d.stall_minutes, coalesce(s.minutes,0) AS minutes
    FROM readings r
    FULL OUTER JOIN daily d USING (vehicle,day)
    LEFT JOIN stalls s USING (vehicle,day)
)
SELECT
    (SELECT count(*) FROM bronze) AS raw,
    (SELECT count(*) FROM quarantine) AS rejected,
    (SELECT count(*) FROM resolved WHERE resolved_as='pending') AS pending,
    count(*) AS vehicle_days, sum(n) AS accepted, sum(n-keys) AS duplicate_keys,
    sum(delayed) AS late, sum(corrupt) AS invalid_values,
    count(*) FILTER (WHERE n IS NULL OR readings IS NULL OR n != readings OR n != 288
            OR first_tick != day*288 OR last_tick != day*288+287) AS coverage_errors,
    count(*) FILTER (WHERE abs(energy-energy_kwh)>0.001 OR minutes!=stall_minutes)
        AS aggregate_mismatches
FROM audit;
