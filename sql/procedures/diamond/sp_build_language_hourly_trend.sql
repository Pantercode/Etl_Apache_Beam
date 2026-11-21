-- procedure : diamond.sp_build_language_hourly_trend
-- objetivo  : atividade de pull requests por linguagem e hora
-- entrada   : gold.fact_pull_request, gold.dim_repo (versão vigente no evento)
-- saída     : diamond.language_hourly_trend (recalcula as horas tocadas pelo lote)
--
-- A linguagem vem da versão SCD2 do repositório válida no momento do evento:
-- se o repo mudou de linguagem, a hora antiga continua contando para a antiga.
-- Repos sem metadado observado entram como 'sem_metadado'; repos com metadado
-- mas sem linguagem detectada pelo GitHub entram como 'nao_detectada'.

-- Horas da carga do lote + horas de outros lotes re-apontadas pelo SCD2.
CREATE OR REPLACE TEMP TABLE affected_hours AS
SELECT DISTINCT date_key, hour_of_day
FROM etl.dirty_hour
WHERE batch_id = getvariable('batch_id');

DELETE FROM diamond.language_hourly_trend k
USING affected_hours h
WHERE k.date_key = h.date_key AND k.hour_of_day = h.hour_of_day;

INSERT INTO diamond.language_hourly_trend
WITH pr AS (
    SELECT
        p.date_key, p.hour_of_day, p.action, p.is_merged, p.additions, p.deletions,
        r.repo_id, a.actor_id,
        CASE
            WHEN NOT r.has_metadata THEN 'sem_metadado'
            ELSE coalesce(r.language, 'nao_detectada')
        END AS language
    FROM gold.fact_pull_request p
    JOIN affected_hours USING (date_key, hour_of_day)
    JOIN gold.dim_repo r USING (repo_sk)
    JOIN gold.dim_actor a USING (actor_sk)
)
SELECT
    date_key,
    hour_of_day,
    language,
    count(DISTINCT repo_id),
    count(DISTINCT actor_id),
    count(*) FILTER (WHERE action = 'opened'),
    count(*) FILTER (WHERE action = 'closed' AND is_merged),
    coalesce(sum(additions) FILTER (WHERE action = 'closed' AND is_merged), 0),
    coalesce(sum(deletions) FILTER (WHERE action = 'closed' AND is_merged), 0),
    round(count(*) / sum(count(*)) OVER (PARTITION BY date_key, hour_of_day), 4)
FROM pr
GROUP BY date_key, hour_of_day, language;

SELECT count(DISTINCT language) AS languages, count(*) AS rows_rebuilt
FROM diamond.language_hourly_trend JOIN affected_hours USING (date_key, hour_of_day);
