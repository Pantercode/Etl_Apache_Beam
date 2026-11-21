from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from gharchive.config import load_settings


def _load_dotenv(path: Path) -> None:
    """Leitura mínima de .env para uso fora do docker compose (que já injeta as variáveis)."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


@dataclass(frozen=True)
class AssistantSettings:
    project_root: Path
    warehouse_path: Path
    index_path: Path
    api_key: str
    chat_model: str
    embed_model: str
    embed_dim: int = 768
    top_k: int = 6
    candidates: int = 24


def load_assistant_settings() -> AssistantSettings:
    project_root = Path(__file__).resolve().parents[2]
    _load_dotenv(project_root / ".env")
    base = load_settings()
    return AssistantSettings(
        project_root=project_root,
        warehouse_path=base.warehouse_path,
        index_path=Path(os.getenv("ASSISTANT_INDEX_PATH", base.data_root / "assistant" / "index.duckdb")),
        api_key=os.getenv("GEMINI_API_KEY", ""),
        chat_model=os.getenv("GEMINI_CHAT_MODEL", "gemini-3.5-flash,gemini-3.5-flash-lite,gemini-3.1-flash-lite"),
        embed_model=os.getenv("GEMINI_EMBED_MODEL", "gemini-embedding-001"),
    )
