-- severity: error
-- description: Cada chave natural tem exatamente uma versão corrente nas dimensões SCD2.
SELECT 'dim_actor' AS dimensao, actor_id AS chave_natural, count(*) FILTER (WHERE is_current) AS correntes
FROM gold.dim_actor
GROUP BY actor_id
HAVING count(*) FILTER (WHERE is_current) <> 1
UNION ALL
SELECT 'dim_repo', repo_id, count(*) FILTER (WHERE is_current)
FROM gold.dim_repo
GROUP BY repo_id
HAVING count(*) FILTER (WHERE is_current) <> 1;
