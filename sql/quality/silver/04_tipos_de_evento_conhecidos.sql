-- severity: warn
-- description: Tipos de evento fora do catálogo de gold.dim_event_type (novo tipo publicado pelo GitHub).
SELECT event_type, count(*) AS eventos
FROM src_events
WHERE event_type NOT IN (SELECT event_type FROM gold.dim_event_type)
GROUP BY event_type;
