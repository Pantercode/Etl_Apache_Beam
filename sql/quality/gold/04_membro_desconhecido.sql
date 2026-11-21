-- severity: warn
-- description: Menos de 0,1% dos eventos do lote caem no membro desconhecido (-1) das dimensões.
SELECT
    count(*) FILTER (WHERE actor_sk = -1) AS ator_desconhecido,
    count(*) FILTER (WHERE repo_sk = -1)  AS repo_desconhecido,
    count(*)                              AS total
FROM gold.fact_event
WHERE batch_id = getvariable('batch_id')
HAVING (count(*) FILTER (WHERE actor_sk = -1) + count(*) FILTER (WHERE repo_sk = -1)) > 0.001 * count(*);
