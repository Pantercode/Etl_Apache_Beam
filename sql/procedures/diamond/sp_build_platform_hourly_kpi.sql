-- procedure : diamond.sp_build_platform_hourly_kpi
-- objetivo  : indicadores de saúde da plataforma por hora
-- entrada   : gold.fact_event, gold.fact_push, gold.fact_pull_request, dimensões
-- saída     : diamond.platform_hourly_kpi (recalcula as horas tocadas pelo lote)

-- Horas da carga do lote + horas de outros lotes re-apontadas pelo SCD2.
CREATE OR REPLACE TEMP TABLE affected_hours AS
SELECT DISTINCT date_key, hour_of_day
FROM etl.dirty_hour
WHERE batch_id = getvariable('batch_id');

DELETE FROM diamond.platform_hourly_kpi k
USING affected_hours h
WHERE k.date_key = h.date_key AND k.hour_of_day = h.hour_of_day;

INSERT INTO diamond.platform_hourly_kpi
WITH ev AS (
    SELECT f.date_key, f.hour_of_day, f.ref_type, t.event_type, a.actor_id, a.actor_kind, r.repo_id
    FROM gold.fact_event f
    JOIN affected_hours h USING (date_key, hour_of_day)
    JOIN gold.dim_event_type t USING (event_type_key)
    JOIN gold.dim_actor a USING (actor_sk)
    JOIN gold.dim_repo r USING (repo_sk)
),
ev_agg AS (
    SELECT
        date_key, hour_of_day,
        count(*)                                                         AS total_events,
        count(DISTINCT actor_id)                                         AS distinct_actors,
        count(DISTINCT repo_id)                                          AS distinct_repos,
        count(*) FILTER (WHERE actor_kind = 'bot')                       AS bot_events,
        count(*) FILTER (WHERE event_type = 'PushEvent')                 AS push_events,
        count(*) FILTER (WHERE event_type = 'CreateEvent' AND ref_type = 'repository') AS new_repositories,
        count(*) FILTER (WHERE event_type = 'WatchEvent')                AS stars_given
    FROM ev
    GROUP BY ALL
),
push_agg AS (
    SELECT p.date_key, p.hour_of_day, sum(p.commit_count) AS commits_pushed
    FROM gold.fact_push p JOIN affected_hours h USING (date_key, hour_of_day)
    GROUP BY ALL
),
pr_agg AS (
    SELECT
        p.date_key, p.hour_of_day,
        count(*) FILTER (WHERE action = 'opened')                AS prs_opened,
        count(*) FILTER (WHERE action = 'closed' AND is_merged)  AS prs_merged,
        count(*) FILTER (WHERE action = 'closed')                AS prs_closed
    FROM gold.fact_pull_request p JOIN affected_hours h USING (date_key, hour_of_day)
    GROUP BY ALL
)
SELECT
    e.date_key,
    e.hour_of_day,
    e.total_events,
    e.distinct_actors,
    e.distinct_repos,
    round(e.total_events / e.distinct_actors, 3),
    round(e.bot_events / e.total_events, 4),
    e.push_events,
    coalesce(ps.commits_pushed, 0),
    coalesce(pr.prs_opened, 0),
    coalesce(pr.prs_merged, 0),
    round(etl.fn_safe_div(pr.prs_merged, pr.prs_closed), 4),
    e.new_repositories,
    e.stars_given
FROM ev_agg e
LEFT JOIN push_agg ps USING (date_key, hour_of_day)
LEFT JOIN pr_agg pr   USING (date_key, hour_of_day);

SELECT count(*) AS hours_rebuilt, sum(total_events) AS events_covered
FROM diamond.platform_hourly_kpi k
JOIN affected_hours h USING (date_key, hour_of_day);
