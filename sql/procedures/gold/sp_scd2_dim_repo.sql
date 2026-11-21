-- procedure : gold.sp_scd2_dim_repo
-- objetivo  : manter gold.dim_repo como SCD tipo 2, aceitando lotes fora de ordem
-- entrada   : src_events, src_repo_metadata, variáveis batch_id e batch_hour_start
-- saída     : gold.repo_observation, gold.dim_repo, chaves re-apontadas nos fatos,
--             etl.dirty_hour
--
-- Mesmo mecanismo de sp_scd2_dim_actor (observação por lote -> linha do tempo
-- recalculada -> chaves preservadas -> fatos re-apontados), com uma regra a
-- mais: todo evento traz id e nome do repo, mas só PullRequestEvent e
-- ForkEvent trazem linguagem, licença, descrição etc. Numa observação sem
-- metadado esses atributos são herdados da última observação anterior que
-- tinha metadado. Sem isso, cada PushEvent "apagaria" a linguagem e geraria
-- versões falsas.

DELETE FROM gold.repo_observation WHERE batch_id = getvariable('batch_id');

INSERT INTO gold.repo_observation
WITH seen_in_events AS (
    SELECT
        repo_id,
        repo_name,
        min(created_at) OVER (PARTITION BY repo_id) AS first_seen_at
    FROM src_events
    WHERE repo_id IS NOT NULL
    QUALIFY row_number() OVER (PARTITION BY repo_id ORDER BY created_at DESC, event_id DESC) = 1
),
latest_metadata AS (
    -- Observação mais recente de cada repo no lote. Em empate, a base do PR (o
    -- repo do próprio evento) vence o head, que costuma ser um fork.
    SELECT *
    FROM src_repo_metadata
    QUALIFY row_number() OVER (
        PARTITION BY repo_id
        ORDER BY observed_at DESC, CASE source WHEN 'pr_base' THEN 0 WHEN 'forkee' THEN 1 ELSE 2 END
    ) = 1
),
entities AS (
    SELECT repo_id, repo_name, first_seen_at FROM seen_in_events
    UNION ALL
    -- Repos que só aparecem como metadado (ex.: o fork recém-criado de um ForkEvent).
    SELECT m.repo_id, m.repo_full_name, m.observed_at
    FROM latest_metadata m
    WHERE NOT EXISTS (SELECT 1 FROM seen_in_events e WHERE e.repo_id = m.repo_id)
)
SELECT
    e.repo_id,
    getvariable('batch_id'),
    e.first_seen_at,
    coalesce(e.repo_name, m.repo_full_name),
    split_part(coalesce(e.repo_name, m.repo_full_name), '/', 1),
    m.repo_id IS NOT NULL,
    m.language,
    m.description,
    m.default_branch,
    m.is_fork,
    m.license_key
FROM entities e
LEFT JOIN latest_metadata m ON m.repo_id = e.repo_id;

CREATE OR REPLACE TEMP TABLE affected_repo AS
SELECT repo_id FROM gold.repo_observation WHERE batch_id = getvariable('batch_id');

CREATE OR REPLACE TEMP TABLE timeline_repo AS
WITH obs AS (
    SELECT
        o.repo_id, o.batch_id, o.first_seen_at, o.repo_name, o.owner_login,
        CASE WHEN o.has_metadata THEN
            {'language': o.language, 'description': o.description, 'default_branch': o.default_branch,
             'is_fork': o.is_fork, 'license_key': o.license_key}
        END AS meta
    FROM gold.repo_observation o
    WHERE o.repo_id IN (SELECT repo_id FROM affected_repo)
),
filled AS (
    SELECT
        repo_id, batch_id, first_seen_at, repo_name, owner_login,
        last_value(meta IGNORE NULLS) OVER (
            PARTITION BY repo_id ORDER BY first_seen_at, batch_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS m
    FROM obs
),
hashed AS (
    SELECT
        repo_id, batch_id, first_seen_at, repo_name, owner_login,
        struct_extract(m, 'language')       AS language,
        struct_extract(m, 'description')    AS description,
        struct_extract(m, 'default_branch') AS default_branch,
        struct_extract(m, 'is_fork')        AS is_fork,
        struct_extract(m, 'license_key')    AS license_key,
        m IS NOT NULL                       AS has_metadata
    FROM filled
),
with_hash AS (
    SELECT *,
           etl.fn_row_hash([repo_name, owner_login, language, description, default_branch,
                            is_fork::VARCHAR, license_key]) AS row_hash
    FROM hashed
),
starts AS (
    SELECT *
    FROM (
        SELECT *, lag(row_hash) OVER (PARTITION BY repo_id ORDER BY first_seen_at, batch_id) AS prev_hash
        FROM with_hash
    )
    WHERE prev_hash IS DISTINCT FROM row_hash
)
SELECT
    repo_id, repo_name, owner_login, language, description, default_branch, is_fork, license_key,
    has_metadata, row_hash,
    first_seen_at AS valid_from,
    coalesce(lead(first_seen_at) OVER w, etl.fn_high_date()) AS valid_to,
    lead(first_seen_at) OVER w IS NULL                       AS is_current,
    batch_id                                                 AS inserted_batch_id
FROM starts
WINDOW w AS (PARTITION BY repo_id ORDER BY first_seen_at);

CREATE OR REPLACE TEMP TABLE keyed_repo AS
SELECT
    CASE WHEN d.repo_sk IS NULL THEN nextval('gold.seq_repo_sk') ELSE d.repo_sk END AS repo_sk,
    t.*,
    d.repo_sk IS NULL AS is_new_version
FROM timeline_repo t
LEFT JOIN gold.dim_repo d
       ON d.repo_id = t.repo_id
      AND d.valid_from = t.valid_from;

DELETE FROM gold.dim_repo WHERE repo_id IN (SELECT repo_id FROM affected_repo);

INSERT INTO gold.dim_repo
SELECT repo_sk, repo_id, repo_name, owner_login, language, description, default_branch,
       is_fork, license_key, has_metadata, row_hash, valid_from, valid_to, is_current,
       inserted_batch_id
FROM keyed_repo;

CREATE OR REPLACE TEMP TABLE repoint_repo AS
SELECT f.event_id, f.date_key, f.hour_of_day, d.repo_sk AS new_sk
FROM gold.fact_event f
JOIN gold.dim_repo d
  ON d.repo_id = f.repo_id
 AND f.created_at >= d.valid_from AND f.created_at < d.valid_to
WHERE f.repo_id IN (SELECT repo_id FROM affected_repo)
  AND f.batch_id <> getvariable('batch_id')
  AND f.created_at >= getvariable('batch_hour_start')
  AND f.repo_sk <> d.repo_sk;

UPDATE gold.fact_event f        SET repo_sk = r.new_sk FROM repoint_repo r WHERE f.event_id = r.event_id;
-- is_default_branch depende do default_branch da versão do repo: recalcula junto.
UPDATE gold.fact_push f
SET repo_sk           = r.new_sk,
    is_default_branch = CASE WHEN d.default_branch IS NULL THEN NULL ELSE f.branch = d.default_branch END
FROM repoint_repo r
JOIN gold.dim_repo d ON d.repo_sk = r.new_sk
WHERE f.event_id = r.event_id;
UPDATE gold.fact_pull_request f SET repo_sk = r.new_sk FROM repoint_repo r WHERE f.event_id = r.event_id;

DELETE FROM etl.dirty_hour WHERE batch_id = getvariable('batch_id') AND reason = 'scd2_repo';
INSERT INTO etl.dirty_hour
SELECT DISTINCT getvariable('batch_id'), date_key, hour_of_day, 'scd2_repo' FROM repoint_repo;

SELECT
    (SELECT count(*) FROM affected_repo)                                AS repos_in_batch,
    (SELECT count(*) FROM gold.repo_observation
      WHERE batch_id = getvariable('batch_id') AND has_metadata)        AS repos_with_metadata,
    (SELECT count(*) FROM keyed_repo WHERE is_new_version)              AS new_versions,
    (SELECT count(*) FROM repoint_repo)                                 AS facts_repointed,
    (SELECT count(*) FROM gold.dim_repo WHERE is_current)               AS current_rows;
