-- severity: error
-- description: Quantidade de PushEvent em fact_event = linhas de fact_push no lote.
WITH e AS (
    SELECT count(*) AS n FROM gold.fact_event f
    JOIN gold.dim_event_type t USING (event_type_key)
    WHERE f.batch_id = getvariable('batch_id') AND t.event_type = 'PushEvent'
),
p AS (SELECT count(*) AS n FROM gold.fact_push WHERE batch_id = getvariable('batch_id'))
SELECT e.n AS push_events, p.n AS fact_push
FROM e, p
WHERE e.n <> p.n;
