"""Cliente Gemini com retry e as duas operações que o assistente usa."""

from __future__ import annotations

import json
import logging
import os
import re
import time
from collections import deque

import httpx
import numpy as np
from google import genai
from google.genai import errors, types

from assistant.config import AssistantSettings

log = logging.getLogger(__name__)

EMBED_BATCH = 50
# Cota de embeddings por minuto. O free tier do Gemini conta cada texto do lote
# como uma requisição e limita a 100/min; em conta paga aumente pela variável.
EMBED_PER_MINUTE = int(os.getenv("GEMINI_EMBED_PER_MINUTE", "95"))


class _MinuteBudget:
    """Janela deslizante de 60s: espera antes de estourar a cota em vez de tomar 429."""

    def __init__(self, per_minute: int):
        self.per_minute = per_minute
        self.spent: deque[tuple[float, int]] = deque()

    def take(self, n: int) -> None:
        while True:
            now = time.monotonic()
            while self.spent and now - self.spent[0][0] >= 60:
                self.spent.popleft()
            used = sum(k for _, k in self.spent)
            if used + n <= self.per_minute or not self.spent:
                self.spent.append((now, n))
                return
            time.sleep(60 - (now - self.spent[0][0]) + 0.5)


MAX_RETRY_WAIT_S = 90


class QuotaExhausted(RuntimeError):
    """Cota do modelo acabou (ex.: limite diário do free tier)."""


def _retry_delay(exc: errors.APIError) -> float | None:
    match = re.search(r"retry in ([\d.]+)s", str(exc)) or re.search(r"'retryDelay': '(\d+)s'", str(exc))
    return float(match.group(1)) + 1 if match else None


class Gemini:
    """Embeddings + geração com retry, timeout e fallback de modelo.

    GEMINI_CHAT_MODEL aceita uma lista separada por vírgula. Se o primeiro
    modelo estiver sobrecarregado (503) ou não responder no timeout, a mesma
    chamada vai para o próximo. Isso evita que uma pergunta trave porque um
    modelo específico está em pico de demanda.
    """

    def __init__(self, settings: AssistantSettings):
        if not settings.api_key:
            raise RuntimeError("GEMINI_API_KEY não definida (veja .env.example)")
        self.settings = settings
        self.client = genai.Client(
            api_key=settings.api_key,
            http_options=types.HttpOptions(timeout=int(os.getenv("GEMINI_TIMEOUT_MS", "90000"))),
        )
        self.chat_models = [m.strip() for m in settings.chat_model.split(",") if m.strip()]
        self.embed_budget = _MinuteBudget(EMBED_PER_MINUTE)
        logging.getLogger("google_genai.models").setLevel(logging.WARNING)

    def _retry(self, fn, attempts: int = 8, overload_attempts: int | None = None):
        for i in range(attempts):
            try:
                return fn()
            except errors.APIError as exc:
                code = getattr(exc, "code", None)
                retryable = code in (429, 500, 502, 503, 504)
                give_up = overload_attempts is not None and code in (503, 504) and i + 1 >= overload_attempts
                delay = _retry_delay(exc)
                # 429 pedindo espera longa = cota diária esgotada; esperar não resolve.
                if code == 429 and delay and delay > MAX_RETRY_WAIT_S:
                    raise QuotaExhausted(str(exc).splitlines()[0][:200]) from exc
                if not retryable or give_up or i == attempts - 1:
                    raise
                wait = delay or min(2**i * 2, 60)
                log.warning("Gemini %s, nova tentativa em %.0fs", code, wait)
                time.sleep(wait)

    def embed(self, texts: list[str], task_type: str) -> np.ndarray:
        """task_type: RETRIEVAL_DOCUMENT para o corpus, RETRIEVAL_QUERY para perguntas."""
        vectors = []
        for start in range(0, len(texts), EMBED_BATCH):
            batch = texts[start : start + EMBED_BATCH]
            self.embed_budget.take(len(batch))
            resp = self._retry(
                lambda b=batch: self.client.models.embed_content(
                    model=self.settings.embed_model,
                    contents=b,
                    config=types.EmbedContentConfig(task_type=task_type, output_dimensionality=self.settings.embed_dim),
                )
            )
            vectors.extend(e.values for e in resp.embeddings)
        arr = np.asarray(vectors, dtype=np.float32)
        # Com dimensionalidade reduzida o Gemini não devolve vetores normalizados.
        norms = np.linalg.norm(arr, axis=1, keepdims=True)
        return arr / np.clip(norms, 1e-12, None)

    def _generate(self, prompt: str, config: types.GenerateContentConfig):
        last_exc = None
        for n, model in enumerate(self.chat_models):
            is_last = n == len(self.chat_models) - 1
            try:
                return self._retry(
                    lambda m=model: self.client.models.generate_content(model=m, contents=prompt, config=config),
                    overload_attempts=None if is_last else 2,
                )
            except (errors.APIError, httpx.TimeoutException, QuotaExhausted) as exc:
                code = getattr(exc, "code", None)
                switchable = code in (404, 503, 504) or isinstance(exc, httpx.TimeoutException | QuotaExhausted)
                if is_last or not switchable:
                    raise
                reason = "cota esgotada" if isinstance(exc, QuotaExhausted) else (code or "timeout")
                log.warning("modelo %s indisponível (%s), usando %s", model, reason, self.chat_models[n + 1])
                # Modelo sem cota não volta no mesmo processo: tira da frente da fila.
                if isinstance(exc, QuotaExhausted):
                    self.chat_models = self.chat_models[n + 1 :] + [model]
                last_exc = exc
        raise last_exc

    def generate(self, prompt: str, system: str, temperature: float = 0.0) -> str:
        resp = self._generate(prompt, types.GenerateContentConfig(system_instruction=system, temperature=temperature))
        return (resp.text or "").strip()

    def generate_json(self, prompt: str, system: str, schema: dict) -> dict:
        resp = self._generate(
            prompt,
            types.GenerateContentConfig(
                system_instruction=system,
                temperature=0.0,
                response_mime_type="application/json",
                response_json_schema=schema,
            ),
        )
        return json.loads(resp.text)
