"""Execução segura do SQL gerado pelo modelo.

Camadas de proteção, da mais forte para a mais fraca:
  1. conexão DuckDB read_only (o arquivo não pode ser alterado)
  2. exatamente 1 instrução, e ela precisa ser SELECT
  3. bloqueio de funções que leem arquivos ou rede arbitrários
  4. resultado limitado e timeout com interrupt da consulta
"""

from __future__ import annotations

import re
import threading
from dataclasses import dataclass

import duckdb
import pandas as pd

MAX_ROWS = 200
TIMEOUT_S = 20
FORBIDDEN = re.compile(
    r"\b(read_csv\w*|read_json\w*|read_parquet|read_text|read_blob|glob|httpfs|install|load|attach|"
    r"copy|export|pragma|set|call|getenv|sniff_csv)\b",
    re.IGNORECASE,
)


class UnsafeSQL(ValueError):
    pass


@dataclass
class SQLResult:
    sql: str
    frame: pd.DataFrame
    truncated: bool


def validate(con: duckdb.DuckDBPyConnection, sql: str) -> str:
    sql = sql.strip().rstrip(";").strip()
    sql = re.sub(r"^```(?:sql)?|```$", "", sql, flags=re.IGNORECASE).strip()
    statements = con.extract_statements(sql)
    if len(statements) != 1:
        raise UnsafeSQL("envie exatamente uma instrução SQL")
    if statements[0].type != duckdb.StatementType.SELECT:
        raise UnsafeSQL("apenas SELECT é permitido")
    if FORBIDDEN.search(sql):
        raise UnsafeSQL("a consulta usa uma função ou comando não permitido")
    return sql


def run(con: duckdb.DuckDBPyConnection, sql: str) -> SQLResult:
    sql = validate(con, sql)
    timer = threading.Timer(TIMEOUT_S, con.interrupt)
    timer.start()
    try:
        frame = con.execute(f"SELECT * FROM ({sql}) AS q LIMIT {MAX_ROWS + 1}").fetchdf()
    finally:
        timer.cancel()
    truncated = len(frame) > MAX_ROWS
    return SQLResult(sql, frame.head(MAX_ROWS), truncated)


def schema_summary(con: duckdb.DuckDBPyConnection) -> str:
    """Esquema compacto do warehouse com os comentários do catálogo, para o prompt de SQL."""
    rows = con.execute(
        """
        SELECT c.schema_name || '.' || c.table_name AS tbl,
               coalesce(t.comment, v.comment)       AS tbl_comment,
               string_agg(c.column_name || ' ' || c.data_type
                          || coalesce(' -- ' || c.comment, ''), E'\n    ' ORDER BY c.column_index) AS cols
        FROM duckdb_columns() c
        LEFT JOIN duckdb_tables() t ON t.schema_name = c.schema_name AND t.table_name = c.table_name
        LEFT JOIN duckdb_views()  v ON v.schema_name = c.schema_name AND v.view_name = c.table_name
        WHERE c.schema_name IN ('bronze', 'silver', 'gold', 'diamond', 'etl')
          AND c.database_name = current_database()
        GROUP BY ALL
        ORDER BY tbl
        """
    ).fetchall()
    return "\n\n".join(f"{tbl}: {comment or ''}\n    {cols}" for tbl, comment, cols in rows)
