-- procedure : gold.sp_scd2_dim_actor
-- objetivo  : manter gold.dim_actor como SCD tipo 2, aceitando lotes fora de ordem
-- entrada   : src_events, variáveis batch_id e batch_hour_start
-- saída     : gold.actor_observation, gold.dim_actor, chaves re-apontadas nos fatos,
--             etl.dirty_hour
--
-- Como funciona:
--   1. grava a observação do lote (último estado do ator na hora). Rodar de
--      novo o mesmo lote substitui a observação: idempotente.
--   2. para cada ator observado no lote, remonta a linha do tempo inteira a
--      partir de todas as observações dele, em ordem de first_seen_at.
--      Observações consecutivas com o mesmo hash viram uma versão só.
--   3. versões cujo (actor_id, valid_from) já existia mantêm a mesma actor_sk;
--      só versões realmente novas ganham chave nova.
--   4. fatos de outros lotes a partir desta hora que agora caem em outra
--      versão são re-apontados, e as horas deles marcadas para o diamond.
--
-- Resultado: carregar 10/11 depois de 11/11..30/11 já processados produz a
-- mesma dimensão que teria sido produzida carregando tudo em ordem, sem
-- reprocessar nenhum outro lote.

DELETE FROM gold.actor_observation WHERE batch_id = getvariable('batch_id');

INSERT INTO gold.actor_observation
SELECT
    actor_id,
    getvariable('batch_id'),
    first_seen_at,
    login,
    display_login,
    avatar_url,
    gold.fn_actor_kind(login),
    etl.fn_row_hash([login, display_login, avatar_url])
FROM (
    SELECT
        actor_id,
        actor_login         AS login,
        actor_display_login AS display_login,
        actor_avatar_url    AS avatar_url,
        min(created_at) OVER (PARTITION BY actor_id) AS first_seen_at
    FROM src_events
    WHERE actor_id IS NOT NULL
    QUALIFY row_number() OVER (PARTITION BY actor_id ORDER BY created_at DESC, event_id DESC) = 1
);

CREATE OR REPLACE TEMP TABLE affected_actor AS
SELECT actor_id FROM gold.actor_observation WHERE batch_id = getvariable('batch_id');

CREATE OR REPLACE TEMP TABLE timeline_actor AS
WITH obs AS (
    SELECT o.*,
           lag(row_hash) OVER (PARTITION BY actor_id ORDER BY first_seen_at, batch_id) AS prev_hash
    FROM gold.actor_observation o
    WHERE actor_id IN (SELECT actor_id FROM affected_actor)
),
starts AS (
    SELECT * FROM obs WHERE prev_hash IS DISTINCT FROM row_hash
)
SELECT
    actor_id, login, display_login, avatar_url, actor_kind, row_hash,
    first_seen_at AS valid_from,
    coalesce(lead(first_seen_at) OVER w, etl.fn_high_date()) AS valid_to,
    lead(first_seen_at) OVER w IS NULL                       AS is_current,
    batch_id                                                 AS inserted_batch_id
FROM starts
WINDOW w AS (PARTITION BY actor_id ORDER BY first_seen_at);

CREATE OR REPLACE TEMP TABLE keyed_actor AS
SELECT
    CASE WHEN d.actor_sk IS NULL THEN nextval('gold.seq_actor_sk') ELSE d.actor_sk END AS actor_sk,
    t.*,
    d.actor_sk IS NULL AS is_new_version
FROM timeline_actor t
LEFT JOIN gold.dim_actor d
       ON d.actor_id = t.actor_id
      AND d.valid_from = t.valid_from;

DELETE FROM gold.dim_actor WHERE actor_id IN (SELECT actor_id FROM affected_actor);

INSERT INTO gold.dim_actor
SELECT actor_sk, actor_id, login, display_login, avatar_url, actor_kind, row_hash,
       valid_from, valid_to, is_current, inserted_batch_id
FROM keyed_actor;

-- Re-aponta fatos já carregados por outros lotes. Fatos anteriores a esta hora
-- não mudam: a versão que os cobria só teve o valid_to encurtado.
CREATE OR REPLACE TEMP TABLE repoint_actor AS
SELECT f.event_id, f.date_key, f.hour_of_day, d.actor_sk AS new_sk
FROM gold.fact_event f
JOIN gold.dim_actor d
  ON d.actor_id = f.actor_id
 AND f.created_at >= d.valid_from AND f.created_at < d.valid_to
WHERE f.actor_id IN (SELECT actor_id FROM affected_actor)
  AND f.batch_id <> getvariable('batch_id')
  AND f.created_at >= getvariable('batch_hour_start')
  AND f.actor_sk <> d.actor_sk;

UPDATE gold.fact_event f        SET actor_sk = r.new_sk FROM repoint_actor r WHERE f.event_id = r.event_id;
UPDATE gold.fact_push f         SET actor_sk = r.new_sk FROM repoint_actor r WHERE f.event_id = r.event_id;
UPDATE gold.fact_pull_request f SET actor_sk = r.new_sk FROM repoint_actor r WHERE f.event_id = r.event_id;

DELETE FROM etl.dirty_hour WHERE batch_id = getvariable('batch_id') AND reason = 'scd2_actor';
INSERT INTO etl.dirty_hour
SELECT DISTINCT getvariable('batch_id'), date_key, hour_of_day, 'scd2_actor' FROM repoint_actor;

SELECT
    (SELECT count(*) FROM affected_actor)                                         AS actors_in_batch,
    (SELECT count(*) FROM (
        SELECT actor_id FROM gold.actor_observation
        WHERE actor_id IN (SELECT actor_id FROM affected_actor)
        GROUP BY actor_id HAVING count(*) = 1))                                   AS new_actors,
    (SELECT count(*) FROM keyed_actor WHERE is_new_version)                       AS new_versions,
    (SELECT count(*) FROM repoint_actor)                                          AS facts_repointed,
    (SELECT count(*) FROM gold.dim_actor WHERE is_current)                        AS current_rows;
