"""Partes do assistente que não dependem da API do Gemini."""

import duckdb
import pytest

from assistant import sql_tool
from assistant.bm25 import BM25, tokenize
from assistant.evaluate import match_data


def test_tokenize_quebra_identificadores_e_remove_acentos():
    assert tokenize("Procedure sp_scd2_dim_repo é ótima") == [
        "procedure",
        "sp_scd2_dim_repo",
        "sp",
        "scd2",
        "dim",
        "repo",
        "otima",
    ]


def test_bm25_prioriza_termo_tecnico_exato():
    docs = ["pool duckdb_writer serializa escrita", "dimensão de repositórios", "texto qualquer"]
    scores = BM25(docs).scores("para que serve o duckdb_writer?")
    assert scores.index(max(scores)) == 0


@pytest.mark.parametrize(
    "sql",
    ["DELETE FROM t", "SELECT 1; SELECT 2", "SELECT * FROM read_csv('/etc/passwd')", "ATTACH 'x.db'"],
)
def test_sql_tool_bloqueia_o_que_nao_e_leitura_segura(sql):
    con = duckdb.connect()
    with pytest.raises((sql_tool.UnsafeSQL, duckdb.Error)):
        sql_tool.validate(con, sql)


def test_sql_tool_executa_select_com_limite():
    con = duckdb.connect()
    res = sql_tool.run(con, "SELECT * FROM range(1000)")
    assert len(res.frame) == sql_tool.MAX_ROWS and res.truncated


@pytest.mark.parametrize(
    "answer, truth, kind",
    [
        ("Foram 266.871 eventos [SQL]", 266871, "number"),
        ("Foram 266,871 eventos", 266871, "number"),
        ("A participação foi de 12,35%", 0.12347, "ratio"),
        ("O primeiro foi `NixOS/nixpkgs` [SQL]", "NixOS/nixpkgs", "text"),
    ],
)
def test_match_de_respostas_numericas_e_textuais(answer, truth, kind):
    assert match_data(answer, truth, kind)


def test_match_recusa_numero_errado():
    assert not match_data("Foram 266.870 eventos", 266871, "number")
