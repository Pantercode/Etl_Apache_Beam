"""Proteção contra carga incompleta.

Regra: uma partição já publicada só é substituída se a nova versão estiver
completa. Bronze e silver gravam primeiro em data/_staging/...; a promoção
para o caminho final compara a contagem nova com a do manifesto publicado.
Se a nova tiver menos linhas (além da tolerância), a promoção é recusada, o
staging é descartado e o dado anterior continua intacto.

Isso cobre o caso clássico de reprocessar uma hora e o arquivo de origem vir
truncado, a rede cair no meio ou um filtro novo derrubar linhas sem querer.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
from pathlib import Path

log = logging.getLogger(__name__)

# Fração máxima de encolhimento aceita sem --allow-shrink. O GH Archive é
# imutável depois de publicado, então o padrão é não aceitar perda nenhuma.
DEFAULT_TOLERANCE = float(os.getenv("GHA_SHRINK_TOLERANCE", "0"))


class IncompleteBatchError(RuntimeError):
    pass


def previous_count(manifest: Path, key_path: tuple[str, ...]) -> int | None:
    if not manifest.exists():
        return None
    value = json.loads(manifest.read_text())
    for key in key_path:
        value = value.get(key) if isinstance(value, dict) else None
    return int(value) if value is not None else None


def check_not_shrinking(
    layer: str,
    partition: str,
    new_rows: int,
    old_rows: int | None,
    tolerance: float = DEFAULT_TOLERANCE,
    allow_shrink: bool = False,
) -> None:
    if old_rows is None or allow_shrink:
        return
    floor = old_rows * (1 - tolerance)
    if new_rows < floor:
        raise IncompleteBatchError(
            f"{layer} {partition}: nova carga tem {new_rows} linhas, a publicada tem {old_rows}. "
            "Dado existente preservado. Use --allow-shrink se a redução for intencional."
        )


def promote(staging: Path, final: Path) -> None:
    """Troca a partição final pela de staging. Mantém backup até o fim da troca."""
    final.parent.mkdir(parents=True, exist_ok=True)
    # O backup fica ao lado do staging, fora da árvore lida por Spark/DuckDB.
    backup = staging.with_name(staging.name + ".__previous")
    shutil.rmtree(backup, ignore_errors=True)
    if final.exists():
        final.rename(backup)
    try:
        shutil.move(str(staging), str(final))
    except Exception:
        if backup.exists() and not final.exists():
            backup.rename(final)
        raise
    shutil.rmtree(backup, ignore_errors=True)
    log.info("partição publicada: %s", final)


def staging_dir(data_root: Path, layer: str, partition: str) -> Path:
    path = data_root / "_staging" / layer / partition
    shutil.rmtree(path, ignore_errors=True)
    path.mkdir(parents=True, exist_ok=True)
    return path
