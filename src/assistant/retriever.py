"""Recuperação híbrida em três estágios.

1. Candidatos: para cada reformulação da pergunta, ranking denso (cosseno) e
   ranking lexical (BM25).
2. Fusão: Reciprocal Rank Fusion (k=60) entre todos os rankings. RRF não
   depende da escala dos scores, então dá para misturar cosseno e BM25 sem
   calibrar pesos.
3. Rerank: o Gemini lê os candidatos fundidos e dá nota de 0 a 3 para cada
   um. A ordem final é por nota e, no empate, pela posição do RRF.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from assistant.index import LoadedIndex
from assistant.llm import Gemini

RRF_K = 60

RERANK_SYSTEM = (
    "Você avalia relevância de trechos para responder uma pergunta sobre um projeto de engenharia "
    "de dados. Nota 3 = contém a resposta; 2 = muito útil; 1 = tangencial; 0 = irrelevante."
)

RERANK_SCHEMA = {
    "type": "object",
    "properties": {
        "scores": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {"id": {"type": "integer"}, "score": {"type": "integer"}},
                "required": ["id", "score"],
            },
        }
    },
    "required": ["scores"],
}


@dataclass
class Hit:
    idx: int
    chunk_id: str
    source: str
    kind: str
    title: str
    text: str
    rrf: float
    rerank: int | None = None


def _rrf(rankings: list[list[int]]) -> dict[int, float]:
    fused: dict[int, float] = {}
    for ranking in rankings:
        for pos, idx in enumerate(ranking):
            fused[idx] = fused.get(idx, 0.0) + 1.0 / (RRF_K + pos + 1)
    return fused


class Retriever:
    def __init__(self, index: LoadedIndex, llm: Gemini):
        self.index = index
        self.llm = llm

    def candidates(self, queries: list[str], n: int) -> list[Hit]:
        qvecs = self.llm.embed(queries, "RETRIEVAL_QUERY")
        rankings = []
        for q, v in zip(queries, qvecs, strict=False):
            dense = self.index.matrix @ v
            rankings.append(list(np.argsort(-dense)[: n * 2]))
            lexical = np.asarray(self.index.bm25.scores(q))
            nonzero = int((lexical > 0).sum())
            rankings.append(list(np.argsort(-lexical)[: min(n * 2, nonzero)]))
        fused = sorted(_rrf(rankings).items(), key=lambda kv: -kv[1])[:n]
        ix = self.index
        return [Hit(i, ix.ids[i], ix.sources[i], ix.kinds[i], ix.titles[i], ix.texts[i], s) for i, s in fused]

    def rerank(self, question: str, hits: list[Hit], top_k: int) -> list[Hit]:
        listing = "\n\n".join(f"[{n}] {h.title}\n{h.text[:900]}" for n, h in enumerate(hits))
        prompt = f"Pergunta: {question}\n\nTrechos:\n{listing}\n\nDê uma nota para cada trecho pelo id."
        try:
            result = self.llm.generate_json(prompt, RERANK_SYSTEM, RERANK_SCHEMA)
            scores = {int(s["id"]): int(s["score"]) for s in result.get("scores", [])}
        except Exception:
            scores = {}
        for n, h in enumerate(hits):
            h.rerank = scores.get(n, 0)
        ranked = sorted(hits, key=lambda h: (-(h.rerank or 0), -h.rrf))
        keep = [h for h in ranked if (h.rerank or 0) >= 1][:top_k]
        return keep or ranked[:top_k]

    def search(self, question: str, rewrites: list[str], top_k: int, n_candidates: int) -> list[Hit]:
        queries = [question] + [r for r in rewrites if r and r != question][:3]
        return self.rerank(question, self.candidates(queries, n_candidates), top_k)
