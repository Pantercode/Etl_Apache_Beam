-- Um registro por hora processada. Consolida as evidências de cada etapa
-- (manifestos de landing, bronze e silver) e o status final do lote.
CREATE TABLE IF NOT EXISTS etl.batch (
    batch_id          VARCHAR PRIMARY KEY,      -- AAAAMMDDHH
    hour_label        VARCHAR NOT NULL,         -- rótulo do GH Archive, ex.: 2024-01-15-15
    source_url        VARCHAR,
    source_sha256     VARCHAR,
    source_bytes      BIGINT,
    bronze_accepted   BIGINT,
    bronze_rejected   BIGINT,
    silver_events     BIGINT,
    status            VARCHAR NOT NULL DEFAULT 'running',  -- running | success | failed
    started_at        TIMESTAMP NOT NULL DEFAULT current_localtimestamp(),
    finished_at       TIMESTAMP
);

CREATE SEQUENCE IF NOT EXISTS etl.seq_procedure_run START 1;

-- Log de cada execução de procedure: o equivalente ao histórico de jobs de um SGBD.
CREATE TABLE IF NOT EXISTS etl.procedure_run (
    run_id        BIGINT PRIMARY KEY DEFAULT nextval('etl.seq_procedure_run'),
    procedure     VARCHAR NOT NULL,
    batch_id      VARCHAR,
    status        VARCHAR NOT NULL,              -- success | failed
    metrics       JSON,
    error_message VARCHAR,
    started_at    TIMESTAMP NOT NULL,
    finished_at   TIMESTAMP NOT NULL,
    duration_ms   BIGINT
);

CREATE SEQUENCE IF NOT EXISTS etl.seq_dq_result START 1;

CREATE TABLE IF NOT EXISTS etl.dq_result (
    result_id     BIGINT PRIMARY KEY DEFAULT nextval('etl.seq_dq_result'),
    batch_id      VARCHAR NOT NULL,
    layer         VARCHAR NOT NULL,
    check_name    VARCHAR NOT NULL,
    severity      VARCHAR NOT NULL,              -- error | warn
    description   VARCHAR,
    failed_rows   BIGINT NOT NULL,
    passed        BOOLEAN NOT NULL,
    sample        JSON,
    checked_at    TIMESTAMP NOT NULL DEFAULT current_localtimestamp()
);

-- Horas que precisam ter o diamond recalculado por causa de um lote: as horas
-- do próprio lote e as horas de outros lotes cujos fatos foram re-apontados
-- para outra versão SCD2 (lote atrasado carregado no meio do histórico).
CREATE TABLE IF NOT EXISTS etl.dirty_hour (
    batch_id     VARCHAR NOT NULL,
    date_key     INTEGER NOT NULL,
    hour_of_day  TINYINT NOT NULL,
    reason       VARCHAR NOT NULL,          -- carga | scd2_actor | scd2_repo
    PRIMARY KEY (batch_id, date_key, hour_of_day, reason)
);