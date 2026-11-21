-- procedure : gold.sp_load_fact_push
-- objetivo  : 1 linha por PushEvent com medidas de commits
-- entrada   : src_push_commits, gold.fact_event, gold.dim_repo
-- saída     : gold.fact_push (delete + insert do lote)
--
-- As chaves de ator/repo são herdadas de fact_event para garantir que todos
-- os fatos do mesmo evento apontem para a mesma versão das dimensões.

DELETE FROM gold.fact_push WHERE batch_id = getvariable('batch_id');

INSERT INTO gold.fact_push
WITH push AS (
    SELECT
        event_id,
        any_value(push_id)            AS push_id,
        any_value(branch)             AS branch,
        -- payload.size é o total do push; a lista de commits do GH Archive é
        -- truncada em 20, então contar linhas subestimaria pushes grandes.
        max(coalesce(push_size, 0))   AS commit_count,
        max(coalesce(push_distinct_size, 0)) AS distinct_commit_count,
        count(DISTINCT author_email_sha256)  AS distinct_authors
    FROM src_push_commits
    GROUP BY event_id
)
SELECT
    p.event_id,
    f.date_key,
    f.hour_of_day,
    f.created_at,
    f.actor_sk,
    f.repo_sk,
    p.push_id,
    p.branch,
    CASE WHEN r.default_branch IS NULL THEN NULL ELSE p.branch = r.default_branch END,
    p.commit_count,
    p.distinct_commit_count,
    p.distinct_authors,
    getvariable('batch_id')
FROM push p
JOIN gold.fact_event f ON f.event_id = p.event_id AND f.batch_id = getvariable('batch_id')
LEFT JOIN gold.dim_repo r ON r.repo_sk = f.repo_sk;

SELECT
    count(*)                    AS rows_loaded,
    sum(commit_count)           AS commits,
    count(*) FILTER (WHERE is_default_branch) AS pushes_default_branch
FROM gold.fact_push
WHERE batch_id = getvariable('batch_id');
