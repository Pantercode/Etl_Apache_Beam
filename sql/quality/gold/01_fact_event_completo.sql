-- severity: error
-- description: Todo evento da silver do lote chegou em gold.fact_event.
WITH s AS (SELECT count(*) AS n FROM src_events),
     g AS (SELECT count(*) AS n FROM gold.fact_event WHERE batch_id = getvariable('batch_id'))
SELECT s.n AS silver, g.n AS gold
FROM s, g
WHERE s.n <> g.n;
