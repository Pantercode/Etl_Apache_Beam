-- severity: error
-- description: total_events do KPI horário bate com a contagem de gold.fact_event em cada hora do lote.
WITH g AS (
    SELECT date_key, hour_of_day, count(*) AS n
    FROM gold.fact_event
    WHERE (date_key, hour_of_day) IN (SELECT (date_key, hour_of_day) FROM etl.dirty_hour
                                     WHERE batch_id = getvariable('batch_id'))
    GROUP BY ALL
)
SELECT g.date_key, g.hour_of_day, g.n AS gold, k.total_events AS diamond
FROM g
LEFT JOIN diamond.platform_hourly_kpi k USING (date_key, hour_of_day)
WHERE k.total_events IS DISTINCT FROM g.n;
