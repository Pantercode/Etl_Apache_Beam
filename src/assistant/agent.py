"""Orquestração de uma pergunta.

    pergunta
      -> planejamento (1 chamada): intenção + reformulações de busca
      -> recuperação híbrida + rerank
      -> se a intenção envolve dados: gera SQL, executa read-only, corrige até 2x
      -> resposta final citando as fontes [n] e o resultado da consulta

A separação entre "projeto" e "dados" é o que garante números certos:
número nunca sai da memória do modelo, sai de uma consulta ao warehouse.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field

import duckdb
import pandas as pd

from assistant import sql_tool
from assistant.config import AssistantSettings
from assistant.index import LoadedIndex, warehouse_readonly
from assistant.llm import Gemini
from assistant.retriever import Hit, Retriever

log = logging.getLogger(__name__)

PLAN_SYSTEM = """Você planeja como responder perguntas sobre um projeto de engenharia de dados
(pipeline GH Archive com Apache Beam, PySpark, DuckDB, Airflow, Terraform e CI/CD).
Classifique a intenção:
- "dados": a resposta é um número, ranking ou valor que está nas tabelas do warehouse
- "projeto": a resposta está na documentação, no código, no SQL ou na infraestrutura
- "misto": precisa das duas coisas
Gere também até 3 reformulações curtas da pergunta para busca (inclua termos técnicos
prováveis: nomes de tabelas, procedures, colunas, em português e inglês)."""

PLAN_SCHEMA = {
    "type": "object",
    "properties": {
        "intent": {"type": "string", "enum": ["dados", "projeto", "misto"]},
        "rewrites": {"type": "array", "items": {"type": "string"}},
    },
    "required": ["intent", "rewrites"],
}

SQL_SYSTEM = """Você escreve UMA consulta SELECT em SQL do DuckDB para responder a pergunta.
Regras:
- Use somente as tabelas e colunas do esquema fornecido.
- Prefira as tabelas diamond para KPIs prontos; use gold para detalhes; silver para dados brutos tipados.
- Nas dimensões SCD2 (gold.dim_actor, gold.dim_repo) use is_current = true para o estado atual.
- Membros desconhecidos têm sk = -1; exclua-os de rankings.
- date_key é INTEGER no formato AAAAMMDD; hour_of_day é a hora UTC.
- Taxas e participações já estão entre 0 e 1.
- Retorne só as colunas necessárias, com aliases claros, e ORDER BY + LIMIT em rankings.
- Não use funções de leitura de arquivo nem comandos de escrita."""

SQL_SCHEMA = {
    "type": "object",
    "properties": {"sql": {"type": "string"}, "reasoning": {"type": "string"}},
    "required": ["sql"],
}

ANSWER_SYSTEM = """Você é o assistente técnico do projeto GH Archive Medallion.
Responda em português, de forma direta e precisa.
- Use apenas o CONTEXTO e o RESULTADO SQL fornecidos. Se não houver base, diga que não encontrou.
- Números vêm do RESULTADO SQL: reproduza-os exatamente (pode formatar milhares e porcentagens).
- Cite as fontes no fim das frases com [n], usando a numeração do contexto. Para números do SQL, cite [SQL].
- Quando ajudar, mostre nomes de tabelas, colunas, arquivos e comandos em `código`."""


def frame_to_markdown(df: pd.DataFrame, max_rows: int = 50) -> str:
    if df.empty:
        return "(consulta sem linhas)"
    head = "| " + " | ".join(map(str, df.columns)) + " |"
    sep = "|" + "---|" * len(df.columns)
    body = [
        "| " + " | ".join("" if pd.isna(v) else str(v) for v in row) + " |"
        for row in df.head(max_rows).itertuples(index=False)
    ]
    return "\n".join([head, sep, *body])


@dataclass
class Answer:
    question: str
    text: str
    intent: str
    hits: list[Hit]
    sql: str | None = None
    frame: pd.DataFrame | None = None
    sql_error: str | None = None
    timings: dict[str, float] = field(default_factory=dict)


class Assistant:
    def __init__(self, settings: AssistantSettings, index: LoadedIndex, llm: Gemini | None = None):
        self.settings = settings
        self.llm = llm or Gemini(settings)
        self.retriever = Retriever(index, self.llm)

    def _plan(self, question: str) -> dict:
        try:
            return self.llm.generate_json(f"Pergunta: {question}", PLAN_SYSTEM, PLAN_SCHEMA)
        except Exception as exc:
            # Sem plano, segue pelo caminho mais completo (documentos + SQL).
            log.warning("planejamento falhou (%s); usando intenção 'misto'", exc)
            return {"intent": "misto", "rewrites": []}

    def _query_data(self, question: str, hits: list[Hit], con: duckdb.DuckDBPyConnection):
        schema = sql_tool.schema_summary(con)
        catalog = "\n\n".join(h.text[:1500] for h in hits if h.kind in ("catalog", "sql"))[:6000]
        prompt = f"ESQUEMA:\n{schema}\n\nNOTAS DO CATÁLOGO:\n{catalog}\n\nPERGUNTA: {question}"
        last_error = None
        for _ in range(3):
            attempt = (
                prompt
                if last_error is None
                else (
                    f"{prompt}\n\nA consulta anterior falhou:\n{last_error[0]}\nErro: {last_error[1]}\n"
                    "Corrija a consulta."
                )
            )
            sql = self.llm.generate_json(attempt, SQL_SYSTEM, SQL_SCHEMA)["sql"]
            try:
                return sql_tool.run(con, sql), None
            except (duckdb.Error, sql_tool.UnsafeSQL) as exc:
                last_error = (sql, str(exc).splitlines()[0][:400])
        return None, last_error

    def ask(self, question: str) -> Answer:
        t = {}
        t0 = time.perf_counter()
        plan = self._plan(question)
        t["planejamento"] = time.perf_counter() - t0

        t0 = time.perf_counter()
        hits = self.retriever.search(question, plan.get("rewrites", []), self.settings.top_k, self.settings.candidates)
        t["recuperacao"] = time.perf_counter() - t0

        result, error = None, None
        if plan["intent"] in ("dados", "misto"):
            t0 = time.perf_counter()
            with warehouse_readonly(self.settings) as con:
                if con is None:
                    error = (None, "warehouse ainda não existe; rode o pipeline primeiro")
                else:
                    result, error = self._query_data(question, hits, con)
            t["sql"] = time.perf_counter() - t0

        context = "\n\n".join(f"[{n}] ({h.source}) {h.text[:2200]}" for n, h in enumerate(hits, 1))
        sql_block = "não executado"
        if result is not None:
            sql_block = f"```sql\n{result.sql}\n```\n{frame_to_markdown(result.frame)}"
            if result.truncated:
                sql_block += f"\n(resultado truncado em {sql_tool.MAX_ROWS} linhas)"
        elif error:
            sql_block = f"falhou: {error[1]}"

        t0 = time.perf_counter()
        text = self.llm.generate(
            f"PERGUNTA: {question}\n\nCONTEXTO:\n{context}\n\nRESULTADO SQL:\n{sql_block}", ANSWER_SYSTEM
        )
        t["resposta"] = time.perf_counter() - t0
        return Answer(
            question=question,
            text=text,
            intent=plan["intent"],
            hits=hits,
            sql=result.sql if result else (error[0] if error else None),
            frame=result.frame if result else None,
            sql_error=error[1] if error else None,
            timings=t,
        )
