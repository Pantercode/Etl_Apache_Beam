"""Regras de aceite de uma linha do GH Archive na camada bronze.

A bronze preserva o dado como veio: os blocos actor/repo/org/payload são
mantidos como texto JSON, sem achatar nem tipar. Aqui só se decide se a linha
é um evento minimamente válido; o que não for vai para a dead-letter com o
motivo, e nunca é descartado em silêncio.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

import pyarrow as pa

REQUIRED_FIELDS = ("id", "type", "created_at", "actor", "repo")

BRONZE_SCHEMA = pa.schema(
    [
        ("event_id", pa.string()),
        ("event_type", pa.string()),
        ("created_at", pa.string()),
        ("is_public", pa.bool_()),
        ("actor_json", pa.string()),
        ("repo_json", pa.string()),
        ("org_json", pa.string()),
        ("payload_json", pa.string()),
        ("_batch_id", pa.string()),
        ("_source_file", pa.string()),
        ("_ingested_at", pa.string()),
        ("_record_hash", pa.string()),
    ]
)


@dataclass
class Rejected(Exception):
    reason: str
    raw: str

    def as_record(self, batch_id: str, source_file: str) -> dict:
        return {
            "batch_id": batch_id,
            "source_file": source_file,
            "reason": self.reason,
            "raw_preview": self.raw[:2000],
        }


def _dump(value) -> str | None:
    if value is None:
        return None
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def parse_line(line: str, batch_id: str, source_file: str, ingested_at: str) -> dict:
    raw = line.strip()
    if not raw:
        raise Rejected("linha_vazia", line)

    try:
        event = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise Rejected(f"json_invalido: {exc.msg}", raw) from None

    if not isinstance(event, dict):
        raise Rejected("raiz_nao_e_objeto", raw)

    missing = [f for f in REQUIRED_FIELDS if event.get(f) in (None, "")]
    if missing:
        raise Rejected(f"campos_obrigatorios_ausentes: {','.join(missing)}", raw)

    event_id = str(event["id"])
    if not event_id.isdigit():
        raise Rejected("id_nao_numerico", raw)

    return {
        "event_id": event_id,
        "event_type": event["type"],
        "created_at": event["created_at"],
        "is_public": bool(event.get("public", True)),
        "actor_json": _dump(event["actor"]),
        "repo_json": _dump(event["repo"]),
        "org_json": _dump(event.get("org")),
        "payload_json": _dump(event.get("payload")),
        "_batch_id": batch_id,
        "_source_file": source_file,
        "_ingested_at": ingested_at,
        "_record_hash": hashlib.sha256(raw.encode("utf-8")).hexdigest(),
    }
