"""Procedures da gold/diamond executadas de verdade no DuckDB com silver sintética.

Cenário (3 horas):
    10h  ator 1 = "ana",  repo 7 só com nome (PushEvent)
    11h  ator 1 renomeia para "ana-dev"; repo 7 aparece num PR com language=Go
    12h  ator 1 continua "ana-dev"; repo 7 volta a aparecer só por PushEvent
"""

from dataclasses import replace

import duckdb
import pytest

from gharchive import warehouse
from gharchive.config import Batch, load_settings
from gharchive.procedures import LAYERS

HOURS = ["2024-01-15-10", "2024-01-15-11", "2024-01-15-12"]
LOGIN = {"2024-01-15-10": "ana", "2024-01-15-11": "ana-dev", "2024-01-15-12": "ana-dev"}


def _write_silver(settings, label: str) -> None:
    b = Batch.from_label(label)
    ts = f"TIMESTAMP '{b.hour_start:%Y-%m-%d %H}:10:00'"
    eid = int(b.batch_id) * 10
    con = duckdb.connect()

    def out(table: str, sql: str) -> None:
        folder = b.silver_dir(settings, table) if table != "bronze" else b.bronze_dir(settings)
        folder.mkdir(parents=True, exist_ok=True)
        con.execute(f"COPY ({sql}) TO '{(folder / 'part-0.parquet').as_posix()}' (FORMAT parquet)")

    has_pr = label.endswith("11")
    events = f"""
        SELECT {eid} AS event_id, 'PushEvent' AS event_type, {ts} AS created_at,
               1::BIGINT AS actor_id, '{LOGIN[label]}' AS actor_login, '{LOGIN[label]}' AS actor_display_login,
               'https://a/1' AS actor_avatar_url, 7::BIGINT AS repo_id, 'org/svc' AS repo_name,
               NULL::BIGINT AS org_id, NULL AS org_login, NULL AS payload_action, NULL AS ref_type,
               true AS is_public, '{b.batch_id}' AS batch_id, 'h' AS record_hash
        UNION ALL
        SELECT {eid + 1}, 'PullRequestEvent', {ts} + INTERVAL 5 MINUTE, 2, 'bob', 'bob', 'https://a/2',
               7, 'org/svc', NULL, NULL, 'opened', NULL, true, '{b.batch_id}', 'h2'
        WHERE {has_pr}
    """
    out("events", events)
    out("bronze", f"SELECT event_id::VARCHAR AS event_id FROM ({events})")
    out(
        "push_commits",
        f"""
        SELECT {eid} AS event_id, {ts} AS created_at, 99::BIGINT AS push_id, 'main' AS branch,
               3 AS push_size, 3 AS push_distinct_size, 0 AS commit_position, 'sha' AS commit_sha,
               'x' AS author_email_sha256, 'Ana' AS author_name, 'msg' AS message_headline, true AS is_distinct""",
    )
    out(
        "pull_requests",
        f"""
        SELECT {eid + 1} AS event_id, {ts} AS event_created_at, 'opened' AS action, 55::BIGINT AS pr_id,
               1 AS pr_number, 'open' AS state, 't' AS title, 2::BIGINT AS author_id, 'bob' AS author_login,
               'MEMBER' AS author_association, false AS is_draft, false AS is_merged, 1 AS commits,
               10 AS additions, 1 AS deletions, 1 AS changed_files, 0 AS comments, 0 AS review_comments,
               {ts} AS pr_created_at, NULL::TIMESTAMP AS pr_closed_at, NULL::TIMESTAMP AS pr_merged_at,
               'main' AS base_ref, 'f' AS head_ref, 7::BIGINT AS repo_id
        WHERE {has_pr}""",
    )
    out("issues", "SELECT 1::BIGINT AS event_id WHERE false")
    out(
        "repo_metadata",
        f"""
        SELECT {eid + 1}::BIGINT AS event_id, {ts} AS observed_at, 'pr_base' AS source, 7::BIGINT AS repo_id,
               'org/svc' AS repo_full_name, 'org' AS owner_login, 'Organization' AS owner_type,
               'serviço' AS description, false AS is_fork, 'Go' AS language, 'main' AS default_branch,
               'mit' AS license_key, 1 AS stargazers_count, 0 AS forks_count, 0 AS open_issues_count,
               {ts} AS repo_created_at
        WHERE {has_pr}""",
    )
    con.close()


@pytest.fixture()
def settings(tmp_path):
    s = replace(load_settings(), data_root=tmp_path / "data", warehouse_path=tmp_path / "wh.duckdb")
    for label in HOURS:
        _write_silver(s, label)
    return s


def _load(settings, hours, warehouse_name="wh.duckdb"):
    s = replace(settings, warehouse_path=settings.warehouse_path.with_name(warehouse_name))
    con = warehouse.connect(s)
    warehouse.migrate(con, s)
    for label in hours:
        b = Batch.from_label(label)
        warehouse.bind_batch(con, b, s)
        warehouse.register_batch(con, b, s)
        for layer in LAYERS:
            warehouse.run_layer(con, layer, b, s)
            warehouse.run_quality(con, layer, b, s)
        warehouse.close_batch(con, b, "success")
    return con


def test_scd2_versiona_mudanca_real_e_herda_metadado(settings):
    con = _load(settings, HOURS)
    actor = con.execute(
        "SELECT login, valid_from::VARCHAR, valid_to::VARCHAR, is_current FROM gold.dim_actor "
        "WHERE actor_id = 1 ORDER BY valid_from"
    ).fetchall()
    assert actor == [
        ("ana", "2024-01-15 10:10:00", "2024-01-15 11:10:00", False),
        ("ana-dev", "2024-01-15 11:10:00", "9999-12-31 00:00:00", True),
    ]
    # Às 12h o repo só aparece por PushEvent: a linguagem Go é herdada, sem versão nova.
    repo = con.execute(
        "SELECT language, has_metadata, is_current FROM gold.dim_repo WHERE repo_id = 7 ORDER BY valid_from"
    ).fetchall()
    assert repo == [(None, False, False), ("Go", True, True)]


def test_fato_aponta_para_versao_vigente_no_momento_do_evento(settings):
    con = _load(settings, HOURS)
    rows = con.execute(
        "SELECT f.batch_id, a.login FROM gold.fact_event f JOIN gold.dim_actor a USING (actor_sk) "
        "WHERE f.actor_id = 1 ORDER BY f.batch_id"
    ).fetchall()
    assert rows == [("2024011510", "ana"), ("2024011511", "ana-dev"), ("2024011512", "ana-dev")]


def test_lacuna_preenchida_depois_gera_o_mesmo_resultado(settings):
    em_ordem = _load(settings, HOURS, "a.duckdb")
    fora = _load(settings, ["2024-01-15-10", "2024-01-15-12"], "b.duckdb")
    assert warehouse.find_gaps(fora) == ["2024-01-15-11"]
    fora.close()
    fora = _load(settings, ["2024-01-15-11"], "b.duckdb")

    q = (
        "SELECT f.event_id, a.login, a.valid_from, r.language, r.valid_from FROM gold.fact_event f "
        "JOIN gold.dim_actor a USING (actor_sk) JOIN gold.dim_repo r USING (repo_sk) ORDER BY 1"
    )
    assert em_ordem.execute(q).fetchall() == fora.execute(q).fetchall()
    dims = "SELECT actor_id, login, valid_from, valid_to, is_current FROM gold.dim_actor ORDER BY 1, 3"
    assert em_ordem.execute(dims).fetchall() == fora.execute(dims).fetchall()
    assert warehouse.find_gaps(fora) == []


def test_reprocessar_o_mesmo_lote_e_idempotente(settings):
    con = _load(settings, HOURS)
    snapshot = con.execute("SELECT * FROM gold.dim_repo ORDER BY repo_sk").fetchall()
    facts = con.execute("SELECT count(*) FROM gold.fact_event").fetchone()
    con.close()
    con = _load(settings, ["2024-01-15-11"])
    assert con.execute("SELECT * FROM gold.dim_repo ORDER BY repo_sk").fetchall() == snapshot
    assert con.execute("SELECT count(*) FROM gold.fact_event").fetchone() == facts


def test_falha_em_reprocessamento_nao_rebaixa_lote_publicado(settings):
    con = _load(settings, HOURS[:1])
    warehouse.close_batch(con, Batch.from_label(HOURS[0]), "failed")
    assert con.execute("SELECT status FROM etl.batch").fetchone() == ("success",)
