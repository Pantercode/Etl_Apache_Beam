"""BM25 Okapi enxuto. Complementa a busca vetorial onde ela é fraca: nomes
exatos de tabela, coluna, procedure e termos técnicos (sp_scd2_dim_repo,
duckdb_writer, has_metadata...)."""

from __future__ import annotations

import math
import re
import unicodedata
from collections import Counter

STOPWORDS = set(
    "a o os as de da do das dos e é em um uma para por com no na nos nas que qual quais como "
    "se ao à the of and to in is for on with what how which why".split()
)


def tokenize(text: str) -> list[str]:
    text = unicodedata.normalize("NFKD", text.lower())
    text = "".join(c for c in text if not unicodedata.combining(c))
    raw = re.findall(r"[a-z0-9_]+", text)
    tokens = []
    for tok in raw:
        if tok in STOPWORDS or len(tok) < 2:
            continue
        tokens.append(tok)
        # identificadores snake_case também contam pelas partes: dim_repo -> dim, repo
        if "_" in tok:
            tokens.extend(p for p in tok.split("_") if len(p) > 1 and p not in STOPWORDS)
    return tokens


class BM25:
    def __init__(self, docs: list[str], k1: float = 1.4, b: float = 0.75):
        self.k1, self.b = k1, b
        self.docs = [Counter(tokenize(d)) for d in docs]
        self.lengths = [sum(d.values()) for d in self.docs]
        self.avg = sum(self.lengths) / max(len(self.lengths), 1)
        df = Counter()
        for d in self.docs:
            df.update(d.keys())
        n = len(self.docs)
        self.idf = {t: math.log(1 + (n - f + 0.5) / (f + 0.5)) for t, f in df.items()}

    def scores(self, query: str) -> list[float]:
        q = tokenize(query)
        out = []
        for doc, length in zip(self.docs, self.lengths, strict=False):
            s = 0.0
            for t in q:
                tf = doc.get(t)
                if not tf:
                    continue
                s += self.idf[t] * tf * (self.k1 + 1) / (tf + self.k1 * (1 - self.b + self.b * length / self.avg))
            out.append(s)
        return out
