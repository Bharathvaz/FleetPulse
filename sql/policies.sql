-- Compare decision rules on the same simulated vehicle-days, with at most one
-- injected stall per day. Use only on-time context for the two early decisions.
WITH visible AS (
    SELECT DISTINCT vehicle, day, true AS hit FROM initial_incidents
    WHERE kind='charge_stall'
), zero_fill AS (
    -- Forward-fill plugged, request and SoC from the last observed frame and
    -- impute zero power for the gap. Three such ticks would trigger an alert.
    SELECT DISTINCT g.vehicle, g.day, true AS hit
    FROM initial_incidents g
    JOIN silver prev ON prev.vehicle=g.vehicle AND prev.tick=g.start_tick-1
    WHERE g.kind='signal_gap' AND g.samples>=3 AND prev.batch=1
      AND prev.plugged AND prev.requested AND prev.soc_pct<90
), recovered AS (
    SELECT DISTINCT vehicle, day, true AS hit FROM incidents WHERE kind='charge_stall'
), decisions AS (
    SELECT l.vehicle,l.day,l.stall AS truth,
        coalesce(v.hit,false) AS ignore_gaps,
        coalesce(v.hit,false) OR coalesce(z.hit,false) AS assume_zero,
        coalesce(r.hit,false) AS after_replay
    FROM labels l
    LEFT JOIN visible v USING (vehicle, day)
    LEFT JOIN zero_fill z USING (vehicle, day)
    LEFT JOIN recovered r USING (vehicle, day)
), long_form AS (
    UNPIVOT decisions
    ON ignore_gaps, assume_zero, after_replay
    INTO NAME policy VALUE alert
)
SELECT policy, count(*) AS vehicle_days,
    count(*) FILTER (WHERE alert AND truth) AS true_positive,
    count(*) FILTER (WHERE alert AND NOT truth) AS false_positive,
    count(*) FILTER (WHERE NOT alert AND truth) AS false_negative,
    count(*) FILTER (WHERE NOT alert AND NOT truth) AS true_negative
FROM long_form GROUP BY policy ORDER BY policy;
