-- procedure : gold.sp_load_fact_pull_request
-- objetivo  : 1 linha por ação em pull request
-- entrada   : src_pull_requests, gold.fact_event
-- saída     : gold.fact_pull_request (delete + insert do lote)

DELETE FROM gold.fact_pull_request WHERE batch_id = getvariable('batch_id');

INSERT INTO gold.fact_pull_request
SELECT
    pr.event_id,
    f.date_key,
    f.hour_of_day,
    f.created_at,
    f.actor_sk,
    f.repo_sk,
    pr.pr_id,
    pr.pr_number,
    pr.action,
    pr.is_merged,
    pr.is_draft,
    pr.commits,
    pr.additions,
    pr.deletions,
    pr.changed_files,
    CASE
        WHEN pr.action = 'closed' AND pr.pr_created_at IS NOT NULL
        THEN round(date_diff('second', pr.pr_created_at, coalesce(pr.pr_closed_at, f.created_at)) / 3600.0, 2)
    END,
    getvariable('batch_id')
FROM src_pull_requests pr
JOIN gold.fact_event f ON f.event_id = pr.event_id AND f.batch_id = getvariable('batch_id');

SELECT
    count(*)                                              AS rows_loaded,
    count(*) FILTER (WHERE action = 'opened')             AS opened,
    count(*) FILTER (WHERE action = 'closed' AND is_merged) AS merged,
    round(median(hours_to_close), 2)                      AS median_hours_to_close
FROM gold.fact_pull_request
WHERE batch_id = getvariable('batch_id');
