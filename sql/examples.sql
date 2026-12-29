-- Sample both outcomes so the dashboard can demonstrate ambiguity.
WITH ranked AS (
    SELECT *, row_number() OVER (PARTITION BY resolved_as ORDER BY vehicle,day) AS sample
    FROM resolved
)
SELECT r.vehicle, r.day, r.resolved_as, r.start_tick, r.gap_ticks,
       s.tick, strftime(s.observed_at, '%H:%M') AS clock,
       round(s.kw::DOUBLE,2) AS kw, round(s.soc_pct::DOUBLE,1) AS soc,
       s.batch=2 AS delayed, s.temp_c AS temp
FROM ranked r JOIN silver s USING (vehicle,day)
WHERE r.sample<=4 AND s.tick BETWEEN r.start_tick-9 AND r.start_tick+12
ORDER BY r.sample, r.resolved_as, r.vehicle, s.tick;
