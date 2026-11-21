"""Download do arquivo horário do GH Archive para a zona de landing.

O arquivo é gravado primeiro com sufixo .part e só é renomeado quando o
download termina, então um arquivo na landing é sempre um arquivo completo.
Junto dele fica um manifesto com tamanho e SHA-256, usado como evidência de
origem na tabela etl.batch.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import time
from datetime import UTC, datetime
from pathlib import Path

import requests

from gharchive.config import Batch, Settings

log = logging.getLogger(__name__)

CHUNK = 1024 * 1024


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(CHUNK), b""):
            digest.update(block)
    return digest.hexdigest()


def _is_valid_gzip(path: Path) -> bool:
    try:
        with gzip.open(path, "rb") as fh:
            while fh.read(CHUNK):
                pass
        return True
    except (OSError, EOFError):
        return False


def download(batch: Batch, settings: Settings, retries: int = 4, force: bool = False) -> dict:
    target = batch.landing_file(settings)
    manifest_path = target.with_suffix(".manifest.json")

    if target.exists() and manifest_path.exists() and not force:
        manifest = json.loads(manifest_path.read_text())
        if manifest.get("bytes") == target.stat().st_size:
            log.info("landing já contém %s, download ignorado", target.name)
            return manifest

    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(".part")
    url = batch.source_url(settings)

    for attempt in range(1, retries + 1):
        try:
            log.info("baixando %s (tentativa %d/%d)", url, attempt, retries)
            with requests.get(url, stream=True, timeout=(10, 120)) as resp:
                if resp.status_code == 404:
                    raise FileNotFoundError(f"hora ainda não publicada no GH Archive: {url}")
                resp.raise_for_status()
                with tmp.open("wb") as fh:
                    for block in resp.iter_content(CHUNK):
                        fh.write(block)
            if not _is_valid_gzip(tmp):
                raise OSError("arquivo gzip truncado ou corrompido")
            break
        except FileNotFoundError:
            raise
        except (OSError, requests.RequestException) as exc:
            tmp.unlink(missing_ok=True)
            if attempt == retries:
                raise
            wait = 2**attempt
            log.warning("falha no download (%s), nova tentativa em %ss", exc, wait)
            time.sleep(wait)

    tmp.replace(target)
    manifest = {
        "batch_id": batch.batch_id,
        "source_url": url,
        "landing_path": str(target),
        "bytes": target.stat().st_size,
        "sha256": _sha256(target),
        "downloaded_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }
    manifest_path.write_text(json.dumps(manifest, indent=2))
    log.info("landing ok: %s (%.1f MB)", target.name, manifest["bytes"] / CHUNK)
    return manifest
