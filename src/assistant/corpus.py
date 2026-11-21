"""Montagem do corpus do RAG.

Cada fonte é quebrada respeitando a sua estrutura, porque é isso que mais pesa
na precisão da recuperação:

  markdown   por seção (##/###), mantendo o caminho de títulos no chunk
  sql        um chunk por arquivo de procedure/check; DDL por CREATE
  python     um chunk por função/classe de topo, com a docstring do módulo
  yaml/hcl   por arquivo (CI/CD e Terraform)
  catálogo   um chunk por tabela com descrição, grão, colunas e estatísticas
             reais tiradas do warehouse (contagem, nulos, mín/máx, amostra)
"""

from __future__ import annotations

import ast
import re
from dataclasses import dataclass
from pathlib import Path

import duckdb

from gharchive.catalog import CATALOG

MAX_CHARS = 2400


@dataclass
class Chunk:
    chunk_id: str
    source: str  # caminho relativo ou tabela
    kind: str  # doc | sql | code | infra | catalog | runtime
    title: str
    text: str


def _split_long(text: str, limit: int = MAX_CHARS) -> list[str]:
    if len(text) <= limit:
        return [text]
    parts, current = [], ""
    for para in re.split(r"\n\s*\n", text):
        if len(current) + len(para) + 2 > limit and current:
            parts.append(current.strip())
            current = ""
        current += para + "\n\n"
    if current.strip():
        parts.append(current.strip())
    return parts


def markdown_chunks(path: Path, rel: str) -> list[Chunk]:
    lines = path.read_text(encoding="utf-8").splitlines()
    chunks, heads, buf = [], [], []

    def flush():
        body = "\n".join(buf).strip()
        if body:
            title = " > ".join(heads) or rel
            for _i, piece in enumerate(_split_long(body)):
                chunks.append(Chunk(f"{rel}#{len(chunks)}", rel, "doc", title, f"{title}\n\n{piece}"))
        buf.clear()

    in_code = False
    for line in lines:
        if line.startswith("```"):
            in_code = not in_code
        m = None if in_code else re.match(r"^(#{1,3})\s+(.*)", line)
        if m:
            flush()
            level = len(m.group(1))
            heads[:] = heads[: level - 1] + [m.group(2).strip()]
        else:
            buf.append(line)
    flush()
    return chunks


def sql_chunks(path: Path, rel: str) -> list[Chunk]:
    text = path.read_text(encoding="utf-8")
    if "/ddl/" in rel.replace("\\", "/"):
        pieces = re.split(r"(?=^CREATE\s)", text, flags=re.MULTILINE)
        out = []
        for i, piece in enumerate(p for p in pieces if p.strip()):
            m = re.search(
                r"CREATE\s+(?:OR REPLACE\s+)?(?:TABLE|SEQUENCE|SCHEMA)\s+(?:IF NOT EXISTS\s+)?([\w.]+)", piece
            )
            title = f"DDL {m.group(1)}" if m else f"DDL {rel}"
            out.append(Chunk(f"{rel}#{i}", rel, "sql", title, f"{title} ({rel})\n\n{piece.strip()}"))
        return out
    title = f"SQL {path.stem} ({rel})"
    return [Chunk(f"{rel}#{i}", rel, "sql", title, f"{title}\n\n{p}") for i, p in enumerate(_split_long(text, 6000))]


def python_chunks(path: Path, rel: str) -> list[Chunk]:
    source = path.read_text(encoding="utf-8")
    try:
        tree = ast.parse(source)
    except SyntaxError:
        return []
    module_doc = ast.get_docstring(tree) or ""
    lines = source.splitlines()
    out = []
    if module_doc:
        out.append(Chunk(f"{rel}#doc", rel, "code", f"Módulo {rel}", f"Módulo {rel}\n\n{module_doc}"))
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            body = "\n".join(lines[node.lineno - 1 : node.end_lineno])
            title = f"{rel}::{node.name}"
            for i, piece in enumerate(_split_long(body, 4000)):
                out.append(Chunk(f"{title}#{i}", rel, "code", title, f"{title}\n\n{piece}"))
    if not out:
        out.append(Chunk(f"{rel}#0", rel, "code", rel, source[:4000]))
    return out


def infra_chunks(path: Path, rel: str) -> list[Chunk]:
    text = path.read_text(encoding="utf-8")
    return [
        Chunk(f"{rel}#{i}", rel, "infra", f"Arquivo {rel}", f"Arquivo {rel}\n\n{p}")
        for i, p in enumerate(_split_long(text, 4000))
    ]


def project_chunks(root: Path) -> list[Chunk]:
    rules = [
        ("README.md", markdown_chunks),
        ("docs/**/*.md", markdown_chunks),
        ("sql/**/*.sql", sql_chunks),
        ("src/gharchive/**/*.py", python_chunks),
        ("dags/*.py", python_chunks),
        (".github/workflows/*.yml", infra_chunks),
        ("terraform/**/*.tf", infra_chunks),
        ("docker-compose.yml", infra_chunks),
        ("docker/Dockerfile", infra_chunks),
    ]
    chunks = []
    for pattern, fn in rules:
        for path in sorted(root.glob(pattern)):
            if ".terraform" in path.parts or "validacao_rag" in path.name:
                continue
            chunks.extend(fn(path, path.relative_to(root).as_posix()))
    return chunks


def _table_profile(con: duckdb.DuckDBPyConnection, name: str) -> str:
    cols = con.execute(
        "SELECT column_name, data_type FROM duckdb_columns() "
        "WHERE schema_name || '.' || table_name = ? ORDER BY column_index",
        [name],
    ).fetchall()
    if not cols:
        return ""
    rows = con.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
    lines = [f"Linhas atuais: {rows}"]
    for col, dtype in cols[:30]:
        q = f'"{col}"'
        stats = (
            con.execute(
                f"SELECT count(*) - count({q}), approx_count_distinct({q}), "
                f"min({q})::VARCHAR, max({q})::VARCHAR FROM {name}"
            ).fetchone()
            if not dtype.endswith("[]") and dtype not in ("JSON",)
            else (None, None, None, None)
        )
        nulls, distinct, lo, hi = stats
        desc = f"- {col} ({dtype})"
        if nulls is not None:
            desc += f": nulos={nulls}, distintos~{distinct}, min={(lo or '')[:40]}, max={(hi or '')[:40]}"
        lines.append(desc)
    sample = con.execute(f"SELECT * FROM {name} LIMIT 3").fetchdf()
    lines.append("Amostra:\n" + sample.to_string(max_colwidth=40, index=False))
    return "\n".join(lines)


def catalog_chunks(con: duckdb.DuckDBPyConnection | None) -> list[Chunk]:
    out = []
    for t in CATALOG:
        cols = "\n".join(f"- {c}: {d}" for c, d in t.columns.items())
        text = (
            f"Tabela {t.name} | camada {t.layer} | engine {t.engine}\n"
            f"Grão: {t.grain}\nDescrição: {t.description}\nColunas:\n{cols}"
        )
        if con is not None:
            try:
                text += "\n\nPerfil no warehouse:\n" + _table_profile(con, t.name)
            except duckdb.Error:
                pass
        out.append(Chunk(f"catalog:{t.name}", t.name, "catalog", f"Tabela {t.name}", text))
    return out


def runtime_chunks(con: duckdb.DuckDBPyConnection | None) -> list[Chunk]:
    """Estado operacional: lotes, procedures e qualidade. Responde 'o pipeline rodou bem?'."""
    if con is None:
        return []
    out = []
    queries = {
        "Lotes processados (etl.batch)": "SELECT * FROM etl.batch ORDER BY batch_id",
        "Execuções de procedures (etl.procedure_run)": (
            "SELECT procedure, batch_id, status, duration_ms, metrics FROM etl.procedure_run "
            "QUALIFY row_number() OVER (PARTITION BY procedure, batch_id ORDER BY run_id DESC) = 1 "
            "ORDER BY batch_id, run_id"
        ),
        "Resultados de qualidade (etl.dq_result)": (
            "SELECT layer, check_name, severity, passed, failed_rows, batch_id FROM etl.dq_result "
            "QUALIFY row_number() OVER (PARTITION BY batch_id, layer, check_name ORDER BY result_id DESC) = 1 "
            "ORDER BY batch_id, layer, check_name"
        ),
    }
    for title, sql in queries.items():
        try:
            df = con.execute(sql).fetchdf()
        except duckdb.Error:
            continue
        out.append(
            Chunk(
                f"runtime:{title}", title, "runtime", title, f"{title}\n\n{df.to_string(max_colwidth=60, index=False)}"
            )
        )
    return out
