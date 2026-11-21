"""Configuração central do pipeline.

Tudo vem de variáveis de ambiente para que o mesmo código rode no notebook do
desenvolvedor, no container do Airflow e no runner do CI sem alteração.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

HOUR_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}-\d{1,2}$")


@dataclass(frozen=True)
class Settings:
    data_root: Path
    warehouse_path: Path
    sql_root: Path
    source_base_url: str

    @property
    def landing_root(self) -> Path:
        return self.data_root / "landing" / "gharchive"

    @property
    def bronze_root(self) -> Path:
        return self.data_root / "bronze" / "gharchive_events"

    @property
    def bronze_rejected_root(self) -> Path:
        return self.data_root / "bronze" / "_rejected"

    @property
    def silver_root(self) -> Path:
        return self.data_root / "silver"


def load_settings() -> Settings:
    project_root = Path(__file__).resolve().parents[2]
    data_root = Path(os.getenv("GHA_DATA_ROOT", project_root / "data")).resolve()
    return Settings(
        data_root=data_root,
        warehouse_path=Path(os.getenv("GHA_WAREHOUSE_PATH", data_root / "warehouse" / "gharchive.duckdb")).resolve(),
        sql_root=Path(os.getenv("GHA_SQL_ROOT", project_root / "sql")).resolve(),
        source_base_url=os.getenv("GHA_SOURCE_BASE_URL", "https://data.gharchive.org"),
    )


@dataclass(frozen=True)
class Batch:
    """Um lote corresponde a exatamente uma hora do GH Archive."""

    hour_start: datetime

    @classmethod
    def from_label(cls, label: str) -> Batch:
        # O GH Archive usa a hora sem zero à esquerda: 2024-01-15-5, não 2024-01-15-05.
        if not HOUR_PATTERN.match(label):
            raise ValueError(f"hora inválida '{label}', esperado AAAA-MM-DD-H")
        day, hour = label.rsplit("-", 1)
        dt = datetime.strptime(f"{day} {int(hour):02d}", "%Y-%m-%d %H")
        return cls(dt.replace(tzinfo=UTC))

    @property
    def label(self) -> str:
        return f"{self.hour_start:%Y-%m-%d}-{self.hour_start.hour}"

    @property
    def batch_id(self) -> str:
        return f"{self.hour_start:%Y%m%d%H}"

    @property
    def dt(self) -> str:
        return f"{self.hour_start:%Y-%m-%d}"

    @property
    def hour(self) -> int:
        return self.hour_start.hour

    @property
    def partition(self) -> str:
        return f"dt={self.dt}/hour={self.hour:02d}"

    def source_url(self, settings: Settings) -> str:
        return f"{settings.source_base_url}/{self.label}.json.gz"

    def landing_file(self, settings: Settings) -> Path:
        return settings.landing_root / self.partition / f"{self.label}.json.gz"

    def bronze_dir(self, settings: Settings) -> Path:
        return settings.bronze_root / self.partition

    def silver_dir(self, settings: Settings, table: str) -> Path:
        return settings.silver_root / table / self.partition
