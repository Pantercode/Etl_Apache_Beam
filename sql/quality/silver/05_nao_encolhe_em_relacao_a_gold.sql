-- severity: error
-- description: Reprocessar uma hora já carregada nunca pode trazer menos eventos do que a gold já tem; se trouxer, a gold é preservada e o lote para aqui.
WITH nova AS (SELECT count(*) AS n FROM src_events),
     publicada AS (SELECT count(*) AS n FROM gold.fact_event WHERE batch_id = getvariable('batch_id'))
SELECT publicada.n AS eventos_na_gold, nova.n AS eventos_na_nova_carga, publicada.n - nova.n AS faltando
FROM nova, publicada
WHERE nova.n < publicada.n;
