-- procedure : diamond.sp_build_contributor_profile
-- objetivo  : perfil acumulado de cada contribuidor desde o primeiro lote
-- entrada   : fatos da gold + dimensões
-- saída     : diamond.contributor_profile (rebuild completo)
--
-- Segmentação (ordem de precedência):
--   automacao  conta classificada como bot
--   core       pelo menos 1 PR mergeado ou 20+ commits
--   regular    5+ eventos
--   casual     o restante

DELETE FROM diamond.contributor_profile;

INSERT INTO diamond.contributor_profile
WITH ev AS (
    SELECT a.actor_id, f.created_at, f.date_key, f.hour_of_day, f.event_id, t.event_type,
           r.repo_id, r.language
    FROM gold.fact_event f
    JOIN gold.dim_actor a USING (actor_sk)
    JOIN gold.dim_repo r USING (repo_sk)
    JOIN gold.dim_event_type t USING (event_type_key)
    WHERE f.actor_sk <> -1
),
current_actor AS (
    SELECT actor_id, login, actor_kind FROM gold.dim_actor WHERE is_current AND actor_sk <> -1
),
activity AS (
    SELECT
        actor_id,
        min(created_at)                              AS first_seen_at,
        max(created_at)                              AS last_seen_at,
        count(DISTINCT (date_key, hour_of_day))      AS active_hours,
        count(*)                                     AS total_events,
        count(DISTINCT repo_id)                      AS repos_touched
    FROM ev
    GROUP BY actor_id
),
-- Empate na contagem é desfeito pelo nome, para o perfil ser determinístico.
main_type AS (
    SELECT actor_id, event_type AS main_event_type
    FROM (SELECT actor_id, event_type, count(*) AS n FROM ev GROUP BY ALL)
    QUALIFY row_number() OVER (PARTITION BY actor_id ORDER BY n DESC, event_type) = 1
),
main_lang AS (
    SELECT actor_id, language AS main_language
    FROM (SELECT actor_id, language, count(*) AS n FROM ev WHERE language IS NOT NULL GROUP BY ALL)
    QUALIFY row_number() OVER (PARTITION BY actor_id ORDER BY n DESC, language) = 1
),
pushes AS (
    SELECT a.actor_id, sum(p.commit_count) AS commits_pushed
    FROM gold.fact_push p JOIN gold.dim_actor a USING (actor_sk)
    GROUP BY a.actor_id
),
prs AS (
    SELECT a.actor_id,
           count(*) FILTER (WHERE action = 'opened')               AS prs_opened,
           count(*) FILTER (WHERE action = 'closed' AND is_merged) AS prs_merged
    FROM gold.fact_pull_request p JOIN gold.dim_actor a USING (actor_sk)
    GROUP BY a.actor_id
)
SELECT
    c.actor_id,
    c.login,
    c.actor_kind,
    act.first_seen_at,
    act.last_seen_at,
    act.active_hours,
    act.total_events,
    act.repos_touched,
    coalesce(ps.commits_pushed, 0),
    coalesce(pr.prs_opened, 0),
    coalesce(pr.prs_merged, 0),
    mt.main_event_type,
    ml.main_language,
    CASE
        WHEN c.actor_kind = 'bot'                                             THEN 'automacao'
        WHEN coalesce(pr.prs_merged, 0) >= 1 OR coalesce(ps.commits_pushed, 0) >= 20 THEN 'core'
        WHEN act.total_events >= 5                                            THEN 'regular'
        ELSE 'casual'
    END,
    current_localtimestamp()
FROM current_actor c
JOIN activity act USING (actor_id)
LEFT JOIN main_type mt USING (actor_id)
LEFT JOIN main_lang ml USING (actor_id)
LEFT JOIN pushes ps USING (actor_id)
LEFT JOIN prs pr USING (actor_id);

SELECT contributor_segment, count(*) AS contributors
FROM diamond.contributor_profile
GROUP BY ALL
ORDER BY contributors DESC;
