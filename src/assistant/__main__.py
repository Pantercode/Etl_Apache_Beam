"""
python -m assistant index            (re)constrói o índice
python -m assistant ask "pergunta"   responde no terminal
python -m assistant eval             roda o golden set e gera docs/validacao_rag.md
"""

from __future__ import annotations

import argparse
import logging
import os
import sys

from assistant import index
from assistant.agent import Assistant
from assistant.config import load_assistant_settings
from assistant.llm import Gemini

MIN_ACCURACY = float(os.getenv("RAG_MIN_ACCURACY", "80"))


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", stream=sys.stdout)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    p = argparse.ArgumentParser(prog="assistant")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("index")
    ask = sub.add_parser("ask")
    ask.add_argument("question")
    sub.add_parser("eval")
    args = p.parse_args()

    settings = load_assistant_settings()
    llm = Gemini(settings)
    if args.cmd == "index":
        print(f"{index.build(settings, llm)} chunks indexados em {settings.index_path}")
        return 0

    assistant = Assistant(settings, index.load(settings), llm)
    if args.cmd == "ask":
        ans = assistant.ask(args.question)
        print(ans.text)
        if ans.sql:
            print(f"\n-- SQL executado\n{ans.sql}")
        print("\nFontes:", ", ".join(dict.fromkeys(h.source for h in ans.hits)))
        return 0

    from assistant.evaluate import run_eval

    report = run_eval(settings, assistant)
    print(
        f"\nacurácia geral {report['accuracy_total']}% | dados {report['accuracy_dados']}% | "
        f"projeto {report['accuracy_projeto']}% | recall de fontes {report['source_recall_projeto']}%"
    )
    # Gate de aceite do assistente: abaixo do mínimo o comando falha (usado no CI/CD).
    if report["accuracy_total"] < MIN_ACCURACY:
        print(f"REPROVADO: acurácia abaixo do mínimo de {MIN_ACCURACY}%")
        return 1
    print(f"APROVADO: acurácia mínima exigida {MIN_ACCURACY}%")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
