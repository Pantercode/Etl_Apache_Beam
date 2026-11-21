-- procedure : diamond.sp_build_repo_daily_scorecard
-- objetivo  : ranking diário de engajamento por repositório
-- entrada   : fatos da gold + dim_repo/dim_actor
-- saída     : diamond.repo_daily_scorecard (recalcula os dias tocados pelo lote)
--
-- O dia é recalculado inteiro a cada hora carregada, então o ranking de um dia
-- parcial é provisório até a última hora do dia entrar.

CREATE OR REPLACE TEMP TABLE affected_days AS
SELECT DISTINCT date_key FROM etl.dirty_hour WHERE batch_id = getvariable('batch_id');

DELETE FROM diamond.repo_daily_scorecard s
USING affected_days d
WHERE s.date_key = d.date_key;

INSERT INTO diamond.repo_daily_scorecard
WITH ev AS (
    SELECT f.date_key, f.created_at, f.payload_action, t.event_type,
           r.repo_id, r.repo_name, r.language, a.actor_id, a.actor_kind
    FROM gold.fact_event f
    JOIN affected_days USING (date_key)
    JOIN gold.dim_event_type t USING (event_type_key)
    JOIN gold.dim_repo r USING (repo_sk)
    JOIN gold.dim_actor a USING (actor_sk)
    WHERE f.repo_sk <> -1
),
base AS (
    SELECT
        date_key, repo_id,
        arg_max(repo_name, (created_at, repo_name))                         AS repo_name,
        arg_max(language, (created_at, coalesce(language, '')))             AS language,
        count(*)                                                            AS total_events,
        count(*) FILTER (WHERE event_type = 'IssuesEvent' AND payload_action = 'opened') AS issues_opened,
        count(*) FILTER (WHERE event_type = 'WatchEvent')                   AS stars,
        count(*) FILTER (WHERE event_type = 'ForkEvent')                    AS forks,
        count(DISTINCT actor_id) FILTER (WHERE actor_kind = 'humano')       AS human_contributors
    FROM ev
    GROUP BY ALL
),
commits AS (
    SELECT p.date_key, r.repo_id, sum(p.commit_count) AS commits
    FROM gold.fact_push p
    JOIN affected_days USING (date_key)
    JOIN gold.dim_repo r USING (repo_sk)
    GROUP BY ALL
),
prs AS (
    SELECT p.date_key, r.repo_id,
           count(*) FILTER (WHERE action = 'opened')               AS prs_opened,
           count(*) FILTER (WHERE action = 'closed' AND is_merged) AS prs_merged
    FROM gold.fact_pull_request p
    JOIN affected_days USING (date_key)
    JOIN gold.dim_repo r USING (repo_sk)
    GROUP BY ALL
),
scored AS (
    SELECT
        b.date_key, b.repo_id, b.repo_name, b.language, b.total_events,
        coalesce(c.commits, 0)       AS commits,
        coalesce(p.prs_opened, 0)    AS prs_opened,
        coalesce(p.prs_merged, 0)    AS prs_merged,
        b.issues_opened,
        b.stars, b.forks, b.human_contributors
    FROM base b
    LEFT JOIN commits c USING (date_key, repo_id)
    LEFT JOIN prs p     USING (date_key, repo_id)
)
SELECT
    *,
    diamond.fn_engagement_score(commits, prs_opened, prs_merged, issues_opened,
                                stars, forks, human_contributors) AS engagement_score,
    row_number() OVER (
        PARTITION BY date_key
        ORDER BY diamond.fn_engagement_score(commits, prs_opened, prs_merged, issues_opened,
                                             stars, forks, human_contributors) DESC, repo_id
    ) AS rank_in_day
FROM scored;

SELECT count(*) AS repos_scored, max(engagement_score) AS top_score
FROM diamond.repo_daily_scorecard JOIN affected_days USING (date_key);
