"""Runner do warehouse DuckDB: migrações, procedures e checks de qualidade.

O DuckDB não tem stored procedures. O padrão adotado aqui é o mesmo de
ferramentas como dbt/sqlmesh, só que sem o framework:

  * cada procedure é um arquivo .sql versionado em sql/procedures/<camada>/
  * parâmetros chegam via SET VARIABLE e são lidos com getvariable('...')
  * o runner abre a transação, executa o script inteiro e faz COMMIT;
    qualquer erro gera ROLLBACK e nada do lote fica pela metade
  * a última instrução do script é um SELECT de métricas, gravado em
    etl.procedure_run junto com duração e status
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from gharchive.catalog import comment_statements
from gharchive.config import Batch, Settings
from gharchive.procedures import LAYERS, qualified
from gharchive.silver.tables import SILVER_TABLES

log = logging.getLogger(__name__)


class QualityGateError(RuntimeError):
    pass


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def _sql_path(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def connect(settings: Settings, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    if not read_only:
        settings.warehouse_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(settings.warehouse_path), read_only=read_only)
    con.execute("SET TimeZone = 'UTC'")
    return con


# --------------------------------------------------------------------------- migrações


def migrate(con: duckdb.DuckDBPyConnection, settings: Settings) -> list[str]:
    """Aplica os DDLs ainda não aplicados e recria as macros."""
    con.execute("CREATE SCHEMA IF NOT EXISTS etl")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS etl.schema_migration (
            script     VARCHAR PRIMARY KEY,
            checksum   VARCHAR NOT NULL,
            applied_at TIMESTAMP NOT NULL
        )
        """
    )
    applied = dict(con.execute("SELECT script, checksum FROM etl.schema_migration").fetchall())
    newly = []
    for script in sorted((settings.sql_root / "ddl").glob("*.sql")):
        body = script.read_text(encoding="utf-8")
        checksum = hashlib.md5(body.encode()).hexdigest()
        if script.name in applied:
            if applied[script.name] != checksum:
                log.warning("%s mudou depois de aplicado; crie um novo script de migração", script.name)
            continue
        con.execute("BEGIN TRANSACTION")
        try:
            con.execute(body)
            con.execute("INSERT INTO etl.schema_migration VALUES (?, ?, ?)", [script.name, checksum, _now()])
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        newly.append(script.name)
        log.info("migração aplicada: %s", script.name)

    for macro_file in sorted((settings.sql_root / "macros").glob("*.sql")):
        con.execute(macro_file.read_text(encoding="utf-8"))
    apply_comments(con)
    return newly


def apply_comments(con: duckdb.DuckDBPyConnection) -> None:
    """Grava as descrições do catálogo como COMMENT ON nas tabelas existentes."""
    existing = {
        f"{s}.{t}"
        for s, t in con.execute(
            "SELECT schema_name, table_name FROM duckdb_tables() "
            "UNION ALL SELECT schema_name, view_name FROM duckdb_views() WHERE NOT internal"
        ).fetchall()
    }
    for stmt in comment_statements(existing):
        try:
            con.execute(stmt)
        except duckdb.Error:
            # Comentário de coluna em view não é suportado em todas as versões; a
            # descrição da view em si continua aplicada.
            pass


# --------------------------------------------------------------------------- contexto do lote


def bind_batch(con: duckdb.DuckDBPyConnection, batch: Batch, settings: Settings) -> None:
    """Publica as variáveis do lote e cria views temporárias src_* sobre a silver dele."""
    con.execute("SET VARIABLE batch_id = ?", [batch.batch_id])
    con.execute("SET VARIABLE batch_hour_start = ?::TIMESTAMP", [batch.hour_start.replace(tzinfo=None)])

    for table in SILVER_TABLES:
        folder = batch.silver_dir(settings, table)
        if not any(folder.glob("*.parquet")):
            raise FileNotFoundError(f"silver '{table}' ausente para o lote {batch.batch_id}: {folder}")
        con.execute(
            f"CREATE OR REPLACE TEMP VIEW src_{table} AS SELECT * FROM read_parquet('{_sql_path(folder)}/*.parquet')"
        )

    bronze = batch.bronze_dir(settings)
    con.execute(
        f"CREATE OR REPLACE TEMP VIEW src_bronze AS SELECT * FROM read_parquet('{_sql_path(bronze)}/*.parquet')"
    )


def refresh_silver_views(con: duckdb.DuckDBPyConnection, settings: Settings) -> None:
    """Views permanentes bronze/silver sobre todo o histórico, para consulta ad hoc e para o RAG."""
    if any(settings.bronze_root.glob("dt=*/hour=*/*.parquet")):
        con.execute(
            "CREATE OR REPLACE VIEW bronze.gharchive_events AS SELECT * FROM read_parquet("
            f"'{_sql_path(settings.bronze_root)}/dt=*/hour=*/*.parquet', hive_partitioning = true)"
        )
    for table in SILVER_TABLES:
        root = settings.silver_root / table
        if not any(root.glob("dt=*/hour=*/*.parquet")):
            continue
        con.execute(
            f"CREATE OR REPLACE VIEW silver.{table} AS SELECT * FROM read_parquet("
            f"'{_sql_path(root)}/dt=*/hour=*/*.parquet', hive_partitioning = true)"
        )
    apply_comments(con)


# --------------------------------------------------------------------------- controle de lote


def _read_json(path: Path) -> dict:
    return json.loads(path.read_text()) if path.exists() else {}


def register_batch(con: duckdb.DuckDBPyConnection, batch: Batch, settings: Settings) -> None:
    landing = _read_json(batch.landing_file(settings).with_suffix(".manifest.json"))
    bronze = _read_json(batch.bronze_dir(settings) / "_manifest.json")
    silver = _read_json(settings.silver_root / "_manifests" / f"{batch.batch_id}.json")

    con.execute(
        "INSERT INTO etl.batch (batch_id, hour_label, started_at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
        [batch.batch_id, batch.label, _now()],
    )
    con.execute(
        """
        UPDATE etl.batch SET
            source_url      = ?,
            source_sha256   = ?,
            source_bytes    = ?,
            bronze_accepted = ?,
            bronze_rejected = ?,
            silver_events   = ?,
            -- Um lote já concluído continua 'success' durante o reprocessamento:
            -- o dado publicado é o bom até a nova carga terminar.
            status          = CASE WHEN status = 'success' THEN status ELSE 'running' END
        WHERE batch_id = ?
        """,
        [
            landing.get("source_url"),
            landing.get("sha256"),
            landing.get("bytes"),
            bronze.get("accepted"),
            bronze.get("rejected"),
            silver.get("silver_rows", {}).get("events"),
            batch.batch_id,
        ],
    )


def find_gaps(con: duckdb.DuckDBPyConnection, start: Batch | None = None, end: Batch | None = None) -> list[str]:
    """Horas sem lote concluído com sucesso dentro do intervalo.

    Sem intervalo explícito, olha do primeiro ao último lote conhecido: são os
    "buracos" no meio do histórico (o dia de novembro que não rodou), além de
    lotes que ficaram como failed/running.
    """
    bounds = con.execute(
        "SELECT min(strptime(batch_id, '%Y%m%d%H')), max(strptime(batch_id, '%Y%m%d%H')) FROM etl.batch"
    ).fetchone()
    lo = start.hour_start.replace(tzinfo=None) if start else bounds[0]
    hi = end.hour_start.replace(tzinfo=None) if end else bounds[1]
    if lo is None or hi is None:
        return []
    rows = con.execute(
        """
        SELECT h
        FROM unnest(generate_series(?::TIMESTAMP, ?::TIMESTAMP, INTERVAL 1 HOUR)) AS t(h)
        WHERE strftime(h, '%Y%m%d%H') NOT IN (SELECT batch_id FROM etl.batch WHERE status = 'success')
        ORDER BY h
        """,
        [lo, hi],
    ).fetchall()
    return [f"{h:%Y-%m-%d}-{h.hour}" for (h,) in rows]


def close_batch(con: duckdb.DuckDBPyConnection, batch: Batch, status: str) -> None:
    con.execute(
        "INSERT INTO etl.batch (batch_id, hour_label, started_at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
        [batch.batch_id, batch.label, _now()],
    )
    # Falha num reprocessamento de lote que já estava 'success' não rebaixa o
    # status: os gates pararam a carga antes de sobrescrever a gold/diamond e o
    # dado publicado continua válido. A falha fica em etl.procedure_run/dq_result.
    previous = con.execute("SELECT status FROM etl.batch WHERE batch_id = ?", [batch.batch_id]).fetchone()
    if status == "failed" and previous and previous[0] == "success":
        log.warning("lote %s falhou no reprocessamento; dado anterior preservado", batch.batch_id)
        return
    con.execute(
        "UPDATE etl.batch SET status = ?, finished_at = ? WHERE batch_id = ?",
        [status, _now(), batch.batch_id],
    )


# --------------------------------------------------------------------------- procedures


def _result_as_dicts(result) -> list[dict]:
    if result is None or result.description is None:
        return []
    cols = [c[0] for c in result.description]
    return [dict(zip(cols, row, strict=False)) for row in result.fetchall()]


def run_procedure(con: duckdb.DuckDBPyConnection, name: str, batch: Batch, settings: Settings) -> list[dict]:
    layer, proc = qualified(name)
    script = settings.sql_root / "procedures" / layer / f"{proc}.sql"
    body = script.read_text(encoding="utf-8")
    full_name = f"{layer}.{proc}"

    started, t0 = _now(), time.perf_counter()
    con.execute("BEGIN TRANSACTION")
    try:
        metrics = _result_as_dicts(con.execute(body))
        con.execute("COMMIT")
    except Exception as exc:
        con.execute("ROLLBACK")
        _log_run(con, full_name, batch, "failed", None, str(exc), started, t0)
        log.error("%s falhou: %s", full_name, exc)
        raise
    _log_run(con, full_name, batch, "success", metrics, None, started, t0)
    log.info("%s ok em %.1fs %s", full_name, time.perf_counter() - t0, metrics)
    return metrics


def _log_run(con, name, batch, status, metrics, error, started, t0) -> None:
    con.execute(
        """
        INSERT INTO etl.procedure_run
            (procedure, batch_id, status, metrics, error_message, started_at, finished_at, duration_ms)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            name,
            batch.batch_id,
            status,
            json.dumps(metrics, default=str) if metrics is not None else None,
            error,
            started,
            _now(),
            int((time.perf_counter() - t0) * 1000),
        ],
    )


def run_layer(con: duckdb.DuckDBPyConnection, layer: str, batch: Batch, settings: Settings) -> None:
    for proc in LAYERS[layer]:
        run_procedure(con, f"{layer}.{proc}", batch, settings)


# --------------------------------------------------------------------------- qualidade


def _check_header(body: str, key: str, default: str = "") -> str:
    for line in body.splitlines():
        line = line.strip()
        if line.startswith(f"-- {key}:"):
            return line.split(":", 1)[1].strip()
    return default


def run_quality(con: duckdb.DuckDBPyConnection, layer: str, batch: Batch, settings: Settings) -> list[dict]:
    """Executa os checks da camada. Cada check é um SELECT que devolve as linhas com problema."""
    results = []
    for check in sorted((settings.sql_root / "quality" / layer).glob("*.sql")):
        body = check.read_text(encoding="utf-8")
        severity = _check_header(body, "severity", "error")
        description = _check_header(body, "description")
        rows = _result_as_dicts(con.execute(body))
        passed = len(rows) == 0
        con.execute(
            """
            INSERT INTO etl.dq_result (batch_id, layer, check_name, severity, description,
                                       failed_rows, passed, sample)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                batch.batch_id,
                layer,
                check.stem,
                severity,
                description,
                len(rows),
                passed,
                json.dumps(rows[:5], default=str),
            ],
        )
        results.append({"check": check.stem, "severity": severity, "passed": passed, "failed_rows": len(rows)})
        level = logging.INFO if passed else (logging.ERROR if severity == "error" else logging.WARNING)
        log.log(level, "[%s] %s: %s", layer, check.stem, "ok" if passed else f"{len(rows)} linha(s) com problema")

    blocking = [r for r in results if not r["passed"] and r["severity"] == "error"]
    if blocking:
        raise QualityGateError(
            f"{len(blocking)} check(s) bloqueante(s) falharam na camada {layer}: "
            + ", ".join(r["check"] for r in blocking)
        )
    return results
