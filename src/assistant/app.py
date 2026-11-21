"""Interface do assistente: chat no topo, documentação visual de cada etapa embaixo.

streamlit run src/assistant/app.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from assistant import index as rag_index  # noqa: E402
from assistant.agent import Assistant  # noqa: E402
from assistant.config import load_assistant_settings  # noqa: E402
from gharchive.catalog import CATALOG  # noqa: E402

st.set_page_config(page_title="GH Archive Medallion", layout="wide")
SETTINGS = load_assistant_settings()
IMG_DIR = SETTINGS.project_root / "docs" / "img" / "tabelas"

STAGES = [
    (
        "Bronze",
        "bronze",
        "Apache Beam lê o .json.gz da landing, valida cada linha e grava Parquet bruto. "
        "Linha inválida vai para a dead-letter com o motivo; nada é descartado em silêncio.",
    ),
    (
        "Silver",
        "silver",
        "PySpark aplica schema explícito, deduplica por event_id e achata os payloads "
        "em 5 tabelas. E-mail de autor de commit é pseudonimizado.",
    ),
    (
        "Gold",
        "gold",
        "DuckDB monta a estrela: dim_actor e dim_repo em SCD2 por observação (aceita lote "
        "fora de ordem), dim_date, dim_event_type e 3 fatos com lookup por vigência.",
    ),
    (
        "Diamond",
        "diamond",
        "Produtos de dados: KPI horário, ranking diário de repositórios, tendência por "
        "linguagem e perfil de contribuidores.",
    ),
    ("Controle e qualidade", "etl", "Lotes, execuções de procedures e resultado de cada quality gate."),
]


@st.cache_resource(show_spinner="carregando índice...")
def get_assistant() -> Assistant:
    return Assistant(SETTINGS, rag_index.load(SETTINGS))


@st.cache_data(ttl=300, show_spinner=False)
def table_snapshot(name: str) -> tuple[int | None, pd.DataFrame | None, str | None]:
    try:
        con = duckdb.connect(str(SETTINGS.warehouse_path), read_only=True)
    except duckdb.Error as exc:
        return None, None, f"warehouse indisponível no momento ({str(exc).splitlines()[0]})"
    try:
        rows = con.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
        sample = con.execute(f"SELECT * FROM {name} LIMIT 20").fetchdf()
        return rows, sample, None
    except duckdb.Error as exc:
        return None, None, str(exc).splitlines()[0]
    finally:
        con.close()


def pipeline_diagram() -> str:
    return """
    digraph {
      rankdir=LR; bgcolor="transparent";
      node [shape=box, style="rounded,filled", fontname="Segoe UI", fontsize=11, color="#d0d4da"];
      src  [label="data.gharchive.org\\n.json.gz por hora", fillcolor="#ffffff"];
      land [label="landing\\nrequests + SHA-256", fillcolor="#eef0f3"];
      br   [label="bronze\\nApache Beam", fillcolor="#f1dfd0"];
      dl   [label="dead-letter\\nJSONL", fillcolor="#f6e9e9"];
      sv   [label="silver\\nPySpark", fillcolor="#e3e7eb"];
      gd   [label="gold\\nDuckDB + SCD2", fillcolor="#f3e8c3"];
      dm   [label="diamond\\nDuckDB", fillcolor="#d5ebf3"];
      rag  [label="assistente RAG\\nGemini", fillcolor="#e6e1f2"];
      src -> land -> br -> sv -> gd -> dm -> rag;
      br -> dl [style=dashed];
      gd -> rag [style=dashed];
    }"""


def render_chat() -> None:
    st.title("GH Archive Medallion")
    st.caption(
        "Pergunte sobre os dados carregados ou sobre o projeto. Números saem de SQL executado no warehouse "
        "(somente leitura); explicações saem da documentação, do código e do SQL, sempre com a fonte citada."
    )
    examples = [
        "Qual repositório ficou em 1º no ranking de engajamento de 15/01/2024?",
        "Quantos pull requests foram mergeados às 16h?",
        "Como o SCD2 trata uma hora que não rodou e foi carregada depois?",
        "O que impede um reprocessamento com menos linhas de sobrescrever a gold?",
    ]
    cols = st.columns(len(examples))
    for col, ex in zip(cols, examples, strict=True):
        if col.button(ex, use_container_width=True):
            st.session_state["pending"] = ex

    st.session_state.setdefault("history", [])
    for turn in st.session_state["history"]:
        with st.chat_message(turn["role"]):
            st.markdown(turn["content"])
            if turn.get("sql"):
                with st.expander("SQL executado"):
                    st.code(turn["sql"], language="sql")
                    if turn.get("frame") is not None:
                        st.dataframe(turn["frame"], hide_index=True)
            if turn.get("sources"):
                st.caption("Fontes: " + " · ".join(turn["sources"]))

    question = st.chat_input("Sua pergunta") or st.session_state.pop("pending", None)
    if not question:
        return
    st.session_state["history"].append({"role": "user", "content": question})
    with st.chat_message("user"):
        st.markdown(question)
    with st.chat_message("assistant"), st.spinner("buscando, consultando e redigindo..."):
        try:
            ans = get_assistant().ask(question)
        except FileNotFoundError as exc:
            st.error(str(exc))
            return
        sources = list(dict.fromkeys(h.source for h in ans.hits))
        st.markdown(ans.text)
        if ans.sql:
            with st.expander("SQL executado"):
                st.code(ans.sql, language="sql")
                if ans.frame is not None:
                    st.dataframe(ans.frame, hide_index=True)
        st.caption("Fontes: " + " · ".join(sources))
    st.session_state["history"].append(
        {"role": "assistant", "content": ans.text, "sql": ans.sql, "frame": ans.frame, "sources": sources}
    )


def render_table(t) -> None:
    rows, sample, error = table_snapshot(t.name)
    with st.expander(f"{t.name}  ·  {rows:,} linhas".replace(",", ".") if rows is not None else t.name):
        st.markdown(f"**{t.description}**")
        c1, c2, c3 = st.columns(3)
        c1.metric("linhas", f"{rows:,}".replace(",", ".") if rows is not None else "-")
        c2.metric("colunas", len(t.columns) or (len(sample.columns) if sample is not None else "-"))
        c3.markdown(f"**engine**  \n{t.engine}  \n**grão**  \n{t.grain}")
        png = IMG_DIR / f"{t.name}.png"
        tab_print, tab_live, tab_cols = st.tabs(["print", "dados ao vivo", "dicionário"])
        with tab_print:
            if png.exists():
                st.image(str(png), use_container_width=True)
            else:
                st.info("print ainda não gerado: python scripts/gerar_prints.py html && ... png")
        with tab_live:
            if error:
                st.warning(error)
            elif sample is not None:
                st.dataframe(sample, hide_index=True, use_container_width=True)
        with tab_cols:
            st.dataframe(
                pd.DataFrame({"coluna": list(t.columns), "descrição": list(t.columns.values())}),
                hide_index=True,
                use_container_width=True,
            )


def render_rag_validation() -> None:
    report_path = SETTINGS.index_path.parent / "eval_report.json"
    if not report_path.exists():
        st.info("Rode `python -m assistant eval` para gerar o relatório de validação.")
        return
    report = json.loads(report_path.read_text(encoding="utf-8"))
    ok = report["accuracy_total"] >= 80
    st.markdown(
        f"Golden set com {len(report['cases'])} perguntas. Gabarito das perguntas de dados calculado por SQL "
        f"no warehouse; perguntas sobre o projeto avaliadas por juiz contra resposta de referência. "
        f"Mínimo exigido: **80%** — status: **{'aprovado' if ok else 'reprovado'}**."
    )
    c = st.columns(4)
    c[0].metric("acurácia geral", f"{report['accuracy_total']}%")
    c[1].metric("dados (SQL)", f"{report['accuracy_dados']}%")
    c[2].metric("projeto (juiz)", f"{report['accuracy_projeto']}%")
    c[3].metric("recall de fontes", f"{report['source_recall_projeto']}%")
    df = pd.DataFrame(
        [
            {
                "id": r["id"],
                "resultado": "acerto" if r["correct"] else "erro",
                "pergunta": r["question"],
                "esperado": r.get("truth", "referência"),
                "tempo (s)": r["latency_s"],
            }
            for r in report["cases"]
        ]
    )
    st.dataframe(df, hide_index=True, use_container_width=True)


def render_docs() -> None:
    st.divider()
    st.header("Documentação por etapa")
    st.graphviz_chart(pipeline_diagram(), use_container_width=True)
    tabs = st.tabs([name for name, _, _ in STAGES] + ["Validação do RAG"])
    for tab, (_, layer, text) in zip(tabs, STAGES, strict=False):
        with tab:
            st.markdown(text)
            for t in [t for t in CATALOG if t.layer == layer]:
                render_table(t)
    with tabs[-1]:
        render_rag_validation()


render_chat()
render_docs()
