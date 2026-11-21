"""Ingestão bronze com Apache Beam.

landing (.json.gz) -> parse/validação -> Parquet particionado por dt/hour
                                      +-> dead-letter (JSONL) com o motivo

Roda no DirectRunner dentro do Airflow (a partir do Beam 2.6x ele delega ao
Prism, o runner local em Go). O mesmo código roda no Dataflow trocando
--runner e os caminhos para gs://, sem mudar a lógica.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime

import apache_beam as beam
from apache_beam.metrics import Metrics
from apache_beam.metrics.metric import MetricsFilter
from apache_beam.options.pipeline_options import PipelineOptions

from gharchive import guard
from gharchive.bronze.parsing import BRONZE_SCHEMA, Rejected, parse_line
from gharchive.config import Batch, Settings

log = logging.getLogger(__name__)

REJECTED_TAG = "rejected"
NAMESPACE = "bronze"


class ParseEvent(beam.DoFn):
    def __init__(self, batch_id: str, source_file: str, ingested_at: str):
        self.batch_id = batch_id
        self.source_file = source_file
        self.ingested_at = ingested_at
        self.accepted = Metrics.counter(NAMESPACE, "accepted")
        self.rejected = Metrics.counter(NAMESPACE, "rejected")

    def process(self, line: str):
        try:
            row = parse_line(line, self.batch_id, self.source_file, self.ingested_at)
        except Rejected as rej:
            self.rejected.inc()
            yield beam.pvalue.TaggedOutput(REJECTED_TAG, json.dumps(rej.as_record(self.batch_id, self.source_file)))
            return
        self.accepted.inc()
        yield row


def _counter(result, name: str) -> int:
    found = result.metrics().query(MetricsFilter().with_namespace(NAMESPACE).with_name(name))
    return sum(c.committed or 0 for c in found["counters"])


def run(batch: Batch, settings: Settings, beam_args: list[str] | None = None, allow_shrink: bool = False) -> dict:
    source = batch.landing_file(settings)
    if not source.exists():
        raise FileNotFoundError(f"landing não encontrada para o lote {batch.batch_id}: {source}")

    final_dir = batch.bronze_dir(settings)
    rejected_final = settings.bronze_rejected_root / batch.partition
    # Grava em staging; a partição publicada só é trocada no fim, se estiver completa.
    out_dir = guard.staging_dir(settings.data_root, "bronze", batch.partition)
    rejected_dir = guard.staging_dir(settings.data_root, "bronze_rejected", batch.partition)

    ingested_at = datetime.now(UTC).isoformat(timespec="seconds")
    options = PipelineOptions(beam_args or ["--runner=DirectRunner"])

    with beam.Pipeline(options=options) as p:
        parsed = (
            p
            | "LerLanding" >> beam.io.ReadFromText(str(source))
            | "ParseValida"
            >> beam.ParDo(ParseEvent(batch.batch_id, source.name, ingested_at)).with_outputs(
                REJECTED_TAG, main="accepted"
            )
        )
        _ = parsed.accepted | "GravarParquet" >> beam.io.WriteToParquet(
            str(out_dir / "part"),
            schema=BRONZE_SCHEMA,
            file_name_suffix=".parquet",
            codec="zstd",
        )
        _ = parsed[REJECTED_TAG] | "GravarDeadLetter" >> beam.io.WriteToText(
            str(rejected_dir / "rejected"), file_name_suffix=".jsonl"
        )

    result = p.result
    stats = {
        "batch_id": batch.batch_id,
        "source_file": source.name,
        "accepted": _counter(result, "accepted"),
        "rejected": _counter(result, "rejected"),
        "ingested_at": ingested_at,
        "output_dir": str(final_dir),
    }
    guard.check_not_shrinking(
        "bronze",
        batch.partition,
        stats["accepted"],
        guard.previous_count(final_dir / "_manifest.json", ("accepted",)),
        allow_shrink=allow_shrink,
    )
    (out_dir / "_manifest.json").write_text(json.dumps(stats, indent=2))
    guard.promote(out_dir, final_dir)
    guard.promote(rejected_dir, rejected_final)
    log.info("bronze ok: %(accepted)s aceitos, %(rejected)s rejeitados", stats)
    return stats
