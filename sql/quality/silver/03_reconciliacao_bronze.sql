-- severity: error
-- description: Eventos distintos da bronze = eventos da silver (nenhuma perda na tipagem).
WITH b AS (SELECT count(DISTINCT event_id) AS n FROM src_bronze),
     s AS (SELECT count(*) AS n FROM src_events)
SELECT b.n AS bronze_distintos, s.n AS silver_eventos, b.n - s.n AS diferenca
FROM b, s
WHERE b.n <> s.n;
