"""Avaliação do assistente contra um golden set.

Duas famílias de pergunta, com critérios diferentes:

  dados    a verdade é calculada NA HORA por uma consulta ao warehouse
           (truth_sql), então o gabarito acompanha os dados carregados. A
           resposta passa se contém o valor: número exato (aceita 1.234 /
           1,234 / 1234), proporção com tolerância de 0,1 ponto percentual,
           ou texto contido.
  projeto  avaliação por juiz (Gemini) contra uma resposta de referência +
           recall das fontes esperadas entre os trechos recuperados.

Saídas: data/assistant/eval_report.json e docs/validacao_rag.md.
"""

from __future__ import annotations

import json
import re
import statistics
import time
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from assistant.agent import Assistant
from assistant.config import AssistantSettings

GOLDEN = Path(__file__).parent / "eval" / "golden.json"

JUDGE_SYSTEM = (
    "Você é um avaliador rigoroso. Compare a RESPOSTA com a REFERÊNCIA. Marque correta=true "
    "somente se a resposta contém os fatos essenciais da referência sem contradizê-la. "
    "Detalhes extras corretos não penalizam."
)
JUDGE_SCHEMA = {
    "type": "object",
    "properties": {"correta": {"type": "boolean"}, "justificativa": {"type": "string"}},
    "required": ["correta", "justificativa"],
}


def _numbers(text: str) -> list[float]:
    found = []
    for raw in re.findall(r"\d[\d.,]*", text):
        raw = raw.rstrip(".,")
        candidates = {raw.replace(".", "").replace(",", ""), raw.replace(",", "")}
        if raw.count(",") == 1 and raw.count(".") == 0:
            candidates.add(raw.replace(",", "."))
        if raw.count(".") > 0 and raw.count(",") == 1:
            candidates.add(raw.replace(".", "").replace(",", "."))
        for c in candidates:
            try:
                found.append(float(c))
            except ValueError:
                pass
    return found


def match_data(answer: str, truth, kind: str) -> bool:
    if truth is None:
        return False
    if kind == "text":
        norm = lambda s: re.sub(r"\s+", " ", str(s).lower())  # noqa: E731
        return norm(truth) in norm(answer)
    nums = _numbers(answer)
    if kind == "ratio":
        pct = float(truth) * 100
        return any(abs(n - pct) <= 0.1 or abs(n - float(truth)) <= 0.001 for n in nums)
    return any(abs(n - float(truth)) < 0.5 for n in nums)


def run_eval(settings: AssistantSettings, assistant: Assistant) -> dict:
    cases = json.loads(GOLDEN.read_text(encoding="utf-8"))
    con = duckdb.connect(str(settings.warehouse_path), read_only=True)
    truths = {}
    for c in cases:
        if c["category"] == "dados":
            row = con.execute(c["truth_sql"]).fetchone()
            truths[c["id"]] = row[0] if row else None
    con.close()

    results = []
    for c in cases:
        t0 = time.perf_counter()
        try:
            ans = assistant.ask(c["question"])
        except Exception as exc:  # falha de API conta como erro do assistente, não derruba a avaliação
            msg = str(exc).splitlines()[0][:200]
            results.append(
                {
                    "id": c["id"],
                    "category": c["category"],
                    "question": c["question"],
                    "answer": f"(falhou: {msg})",
                    "sql": None,
                    "sources": [],
                    "correct": False,
                    "source_hit": False,
                    "truth": truths.get(c["id"]),
                    "latency_s": round(time.perf_counter() - t0, 2),
                }
            )
            print(f"[ERR] {c['id']} falhou: {msg}")
            continue
        latency = time.perf_counter() - t0
        sources = [h.source for h in ans.hits]
        entry = {
            "id": c["id"],
            "category": c["category"],
            "question": c["question"],
            "answer": ans.text,
            "intent": ans.intent,
            "sql": ans.sql,
            "sources": sources,
            "latency_s": round(latency, 2),
        }
        if c["category"] == "dados":
            truth = truths[c["id"]]
            entry["truth"] = truth
            entry["correct"] = match_data(ans.text, truth, c["match"])
        else:
            expected = c["expected_sources"]
            entry["source_hit"] = any(any(e in s for s in sources) for e in expected)
            verdict = assistant.llm.generate_json(
                f"PERGUNTA: {c['question']}\nREFERÊNCIA: {c['reference']}\nRESPOSTA: {ans.text}",
                JUDGE_SYSTEM,
                JUDGE_SCHEMA,
            )
            entry["correct"] = bool(verdict["correta"])
            entry["judge"] = verdict["justificativa"]
        results.append(entry)
        print(f"[{'OK ' if entry['correct'] else 'ERR'}] {c['id']} {latency:5.1f}s  {c['question'][:70]}")

    def acc(items):
        return round(100 * sum(r["correct"] for r in items) / len(items), 1) if items else None

    data = [r for r in results if r["category"] == "dados"]
    proj = [r for r in results if r["category"] == "projeto"]
    report = {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "chat_model": settings.chat_model.split(",")[0],
        "chat_fallbacks": settings.chat_model.split(",")[1:],
        "models_used_last": assistant.llm.chat_models,
        "embed_model": settings.embed_model,
        "accuracy_total": acc(results),
        "accuracy_dados": acc(data),
        "accuracy_projeto": acc(proj),
        "source_recall_projeto": round(100 * sum(r["source_hit"] for r in proj) / len(proj), 1) if proj else None,
        "latency_median_s": round(statistics.median(r["latency_s"] for r in results), 2),
        "cases": results,
    }
    out = settings.index_path.parent / "eval_report.json"
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    write_markdown(report, settings.project_root / "docs" / "validacao_rag.md")
    return report


def write_markdown(report: dict, path: Path) -> None:
    lines = [
        "# Validação do assistente RAG",
        "",
        f"Gerado automaticamente por `python -m assistant eval` em {report['generated_at']}.",
        f"Modelo de chat `{report['chat_model']}` (fallback: {', '.join(report['chat_fallbacks']) or 'nenhum'}), "
        f"embeddings `{report['embed_model']}`.",
        "",
        "| métrica | valor |",
        "|---|---|",
        f"| acurácia geral | **{report['accuracy_total']}%** |",
        f"| acurácia em perguntas de dados (gabarito via SQL) | {report['accuracy_dados']}% |",
        f"| acurácia em perguntas sobre o projeto (juiz) | {report['accuracy_projeto']}% |",
        f"| recall de fontes esperadas (projeto) | {report['source_recall_projeto']}% |",
        f"| latência mediana por pergunta | {report['latency_median_s']} s |",
        "",
        "## Casos",
        "",
        "| id | resultado | pergunta | esperado | tempo |",
        "|---|---|---|---|---|",
    ]
    for r in report["cases"]:
        expected = r.get("truth", "referência + juiz")
        if isinstance(expected, float):
            expected = f"{expected:.4f}"
        status = "acerto" if r["correct"] else "erro"
        lines.append(f"| {r['id']} | {status} | {r['question']} | {expected} | {r['latency_s']}s |")
    lines += ["", "## Respostas", ""]
    for r in report["cases"]:
        lines += [f"### {r['id']} - {r['question']}", "", r["answer"], ""]
        if r.get("sql"):
            lines += ["```sql", r["sql"], "```", ""]
    path.write_text("\n".join(lines), encoding="utf-8")
