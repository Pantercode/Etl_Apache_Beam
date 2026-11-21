-- procedure : gold.sp_load_fact_event
-- objetivo  : carregar o fato de eventos do lote com chaves das dimensões
-- entrada   : src_events, gold.dim_actor, gold.dim_repo, gold.dim_event_type
-- saída     : gold.fact_event (delete + insert do lote), etl.dirty_hour
--
-- O lookup nas dimensões SCD2 é por vigência (point-in-time): o evento aponta
-- para a versão do ator/repo válida no instante em que aconteceu. Sem match,
-- cai no membro desconhecido (-1) e o check de qualidade acusa.

DELETE FROM gold.fact_event WHERE batch_id = getvariable('batch_id');

INSERT INTO gold.fact_event
SELECT
    e.event_id,
    gold.fn_date_key(e.created_at),
    hour(e.created_at),
    e.created_at,
    coalesce(t.event_type_key, -1),
    coalesce(a.actor_sk, -1),
    coalesce(r.repo_sk, -1),
    e.actor_id,
    e.repo_id,
    e.org_id,
    e.payload_action,
    e.ref_type,
    e.is_public,
    getvariable('batch_id')
FROM src_events e
LEFT JOIN gold.dim_event_type t ON t.event_type = e.event_type
LEFT JOIN gold.dim_actor a
       ON a.actor_id = e.actor_id
      AND e.created_at >= a.valid_from AND e.created_at < a.valid_to
LEFT JOIN gold.dim_repo r
       ON r.repo_id = e.repo_id
      AND e.created_at >= r.valid_from AND e.created_at < r.valid_to;

DELETE FROM etl.dirty_hour WHERE batch_id = getvariable('batch_id') AND reason = 'carga';
INSERT INTO etl.dirty_hour
SELECT DISTINCT getvariable('batch_id'), date_key, hour_of_day, 'carga'
FROM gold.fact_event
WHERE batch_id = getvariable('batch_id');

SELECT
    count(*)                                   AS rows_loaded,
    count(*) FILTER (WHERE actor_sk = -1)      AS unknown_actor,
    count(*) FILTER (WHERE repo_sk = -1)       AS unknown_repo,
    count(*) FILTER (WHERE event_type_key = -1) AS unknown_event_type
FROM gold.fact_event
WHERE batch_id = getvariable('batch_id');
