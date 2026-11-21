-- severity: error
-- description: Versões SCD2 de uma mesma chave não se sobrepõem e não deixam buracos.
WITH v AS (
    SELECT 'dim_actor' AS dimensao, actor_id AS chave, valid_from, valid_to,
           lead(valid_from) OVER (PARTITION BY actor_id ORDER BY valid_from) AS proximo_inicio
    FROM gold.dim_actor
    UNION ALL
    SELECT 'dim_repo', repo_id, valid_from, valid_to,
           lead(valid_from) OVER (PARTITION BY repo_id ORDER BY valid_from)
    FROM gold.dim_repo
)
SELECT *
FROM v
WHERE valid_from >= valid_to
   OR (proximo_inicio IS NOT NULL AND valid_to <> proximo_inicio);
