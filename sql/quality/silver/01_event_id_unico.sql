-- severity: error
-- description: Cada event_id aparece uma única vez na silver do lote.
SELECT event_id, count(*) AS ocorrencias
FROM src_events
GROUP BY event_id
HAVING count(*) > 1;
