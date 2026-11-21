"""Índice do RAG persistido em DuckDB (arquivo próprio, fora do warehouse)."""

from __future__ import annotations

import logging
from contextlib import contextmanager
from dataclasses import dataclass

import duckdb
import numpy as np

from assistant import corpus
from assistant.bm25 import BM25
from assistant.config import AssistantSettings
from assistant.llm import Gemini

log = logging.getLogger(__name__)


@contextmanager
def warehouse_readonly(settings: AssistantSettings):
    if not settings.warehouse_path.exists():
        yield None
        return
    con = duckdb.connect(str(settings.warehouse_path), read_only=True)
    try:
        yield con
    finally:
        con.close()


def build(settings: AssistantSettings, llm: Gemini) -> int:
    chunks = corpus.project_chunks(settings.project_root)
    with warehouse_readonly(settings) as wh:
        chunks += corpus.catalog_chunks(wh)
        chunks += corpus.runtime_chunks(wh)
    # Arquivos vazios (__init__.py) geram chunk sem texto; a API de embedding recusa.
    chunks = [c for c in chunks if c.text.strip()]

    log.info("gerando embeddings de %d chunks", len(chunks))
    vectors = llm.embed([c.text for c in chunks], "RETRIEVAL_DOCUMENT")

    settings.index_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(settings.index_path))
    try:
        con.execute("DROP TABLE IF EXISTS chunk")
        con.execute(
            f"CREATE TABLE chunk (chunk_id VARCHAR PRIMARY KEY, source VARCHAR, kind VARCHAR, "
            f"title VARCHAR, text VARCHAR, embedding FLOAT[{settings.embed_dim}])"
        )
        con.executemany(
            "INSERT INTO chunk VALUES (?, ?, ?, ?, ?, ?)",
            [
                (c.chunk_id, c.source, c.kind, c.title, c.text, v.tolist())
                for c, v in zip(chunks, vectors, strict=False)
            ],
        )
    finally:
        con.close()
    return len(chunks)


@dataclass
class LoadedIndex:
    ids: list[str]
    sources: list[str]
    kinds: list[str]
    titles: list[str]
    texts: list[str]
    matrix: np.ndarray
    bm25: BM25

    def __len__(self) -> int:
        return len(self.ids)


def load(settings: AssistantSettings) -> LoadedIndex:
    if not settings.index_path.exists():
        raise FileNotFoundError("índice não encontrado: rode `python -m assistant index`")
    con = duckdb.connect(str(settings.index_path), read_only=True)
    try:
        rows = con.execute("SELECT chunk_id, source, kind, title, text, embedding FROM chunk").fetchall()
    finally:
        con.close()
    ids, sources, kinds, titles, texts, vecs = map(list, zip(*rows, strict=False))
    return LoadedIndex(ids, sources, kinds, titles, texts, np.asarray(vecs, dtype=np.float32), BM25(texts))
