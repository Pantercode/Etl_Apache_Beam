"""Silver com PySpark: tipagem, deduplicaÃ§Ã£o e achatamento dos payloads.

Entrada: bronze do lote (Parquet gerado pelo Beam).
SaÃ­da (Parquet, uma partiÃ§Ã£o dt/hour por tabela):

    events            1 linha por evento, colunas conformadas
    push_commits      1 linha por commit dentro de PushEvent (e-mail pseudonimizado)
    pull_requests     1 linha por PullRequestEvent
    issues            1 linha por IssuesEvent
    repo_metadata     observaÃ§Ãµes de atributos de repositÃ³rio (base/head de PR e forks)

A silver nÃ£o conhece modelo dimensional; ela entrega dado limpo e confiÃ¡vel
para quem vier depois (gold no DuckDB, notebooks, outros consumidores).
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from gharchive import guard
from gharchive.config import Batch, Settings
from gharchive.silver import schemas
from gharchive.silver.tables import SILVER_TABLES

log = logging.getLogger(__name__)

TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ssX"


def build_session(app_name: str = "gharchive-silver") -> SparkSession:
    # Payloads de PR chegam a centenas de KB por linha. Com muitas tasks
    # simultâneas e lote vetorizado padrão (4096 linhas) o heap estoura, então
    # o paralelismo e o tamanho do lote do leitor ficam conservadores.
    return (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("GHA_SPARK_MASTER", "local[4]"))
        .config("spark.driver.memory", os.getenv("GHA_SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.parquet.columnarReaderBatchSize", "512")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def ts(col: str):
    # Gravamos TIMESTAMP_NTZ já em UTC: o Parquet sai sem fuso e o DuckDB lê
    # como TIMESTAMP puro, sem depender de configuração de timezone do leitor.
    return F.to_timestamp(F.col(col), TS_FORMAT).cast("timestamp_ntz")


def transform_events(bronze: DataFrame) -> DataFrame:
    # O GH Archive pode repetir eventos entre arquivos reprocessados; ficamos com
    # uma Ãºnica versÃ£o por event_id, escolhida de forma determinÃ­stica.
    w = Window.partitionBy("event_id").orderBy("_record_hash")
    parsed = (
        bronze.withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .withColumn("actor", F.from_json("actor_json", schemas.ACTOR))
        .withColumn("repo", F.from_json("repo_json", schemas.REPO))
        .withColumn("org", F.from_json("org_json", schemas.ORG))
    )
    return parsed.select(
        F.col("event_id").cast("bigint").alias("event_id"),
        "event_type",
        ts("created_at").alias("created_at"),
        F.col("actor.id").alias("actor_id"),
        F.col("actor.login").alias("actor_login"),
        F.col("actor.display_login").alias("actor_display_login"),
        F.col("actor.avatar_url").alias("actor_avatar_url"),
        F.col("repo.id").alias("repo_id"),
        F.col("repo.name").alias("repo_name"),
        F.col("org.id").alias("org_id"),
        F.col("org.login").alias("org_login"),
        F.get_json_object("payload_json", "$.action").alias("payload_action"),
        F.get_json_object("payload_json", "$.ref_type").alias("ref_type"),
        "is_public",
        F.col("_batch_id").alias("batch_id"),
        F.col("_record_hash").alias("record_hash"),
    ).filter(F.col("created_at").isNotNull() & F.col("actor_id").isNotNull())


def transform_push_commits(bronze: DataFrame) -> DataFrame:
    push = bronze.filter(F.col("event_type") == "PushEvent").withColumn(
        "p", F.from_json("payload_json", schemas.PUSH_PAYLOAD)
    )
    return push.select(
        F.col("event_id").cast("bigint").alias("event_id"),
        ts("created_at").alias("created_at"),
        F.col("p.push_id").alias("push_id"),
        F.regexp_replace("p.ref", "^refs/heads/", "").alias("branch"),
        F.col("p.size").alias("push_size"),
        F.col("p.distinct_size").alias("push_distinct_size"),
        F.posexplode_outer("p.commits").alias("commit_position", "c"),
    ).select(
        "event_id",
        "created_at",
        "push_id",
        "branch",
        "push_size",
        "push_distinct_size",
        "commit_position",
        F.col("c.sha").alias("commit_sha"),
        F.sha2(F.lower(F.trim("c.author.email")), 256).alias("author_email_sha256"),
        F.col("c.author.name").alias("author_name"),
        F.substring(F.split("c.message", "\n").getItem(0), 1, 200).alias("message_headline"),
        F.col("c.distinct").alias("is_distinct"),
    )


def transform_pull_requests(bronze: DataFrame) -> DataFrame:
    pr = bronze.filter(F.col("event_type") == "PullRequestEvent").withColumn(
        "p", F.from_json("payload_json", schemas.PULL_REQUEST_PAYLOAD)
    )
    return pr.select(
        F.col("event_id").cast("bigint").alias("event_id"),
        ts("created_at").alias("event_created_at"),
        F.col("p.action").alias("action"),
        F.col("p.pull_request.id").alias("pr_id"),
        F.col("p.pull_request.number").alias("pr_number"),
        F.col("p.pull_request.state").alias("state"),
        F.substring("p.pull_request.title", 1, 300).alias("title"),
        F.col("p.pull_request.user.id").alias("author_id"),
        F.col("p.pull_request.user.login").alias("author_login"),
        F.col("p.pull_request.author_association").alias("author_association"),
        F.coalesce("p.pull_request.draft", F.lit(False)).alias("is_draft"),
        F.coalesce("p.pull_request.merged", F.lit(False)).alias("is_merged"),
        F.col("p.pull_request.commits").alias("commits"),
        F.col("p.pull_request.additions").alias("additions"),
        F.col("p.pull_request.deletions").alias("deletions"),
        F.col("p.pull_request.changed_files").alias("changed_files"),
        F.col("p.pull_request.comments").alias("comments"),
        F.col("p.pull_request.review_comments").alias("review_comments"),
        ts("p.pull_request.created_at").alias("pr_created_at"),
        ts("p.pull_request.closed_at").alias("pr_closed_at"),
        ts("p.pull_request.merged_at").alias("pr_merged_at"),
        F.col("p.pull_request.base.ref").alias("base_ref"),
        F.col("p.pull_request.head.ref").alias("head_ref"),
        F.col("p.pull_request.base.repo.id").alias("repo_id"),
    )


def transform_issues(bronze: DataFrame) -> DataFrame:
    issues = bronze.filter(F.col("event_type") == "IssuesEvent").withColumn(
        "p", F.from_json("payload_json", schemas.ISSUES_PAYLOAD)
    )
    return issues.select(
        F.col("event_id").cast("bigint").alias("event_id"),
        ts("created_at").alias("event_created_at"),
        F.col("p.action").alias("action"),
        F.col("p.issue.id").alias("issue_id"),
        F.col("p.issue.number").alias("issue_number"),
        F.substring("p.issue.title", 1, 300).alias("title"),
        F.col("p.issue.state").alias("state"),
        F.col("p.issue.state_reason").alias("state_reason"),
        F.col("p.issue.comments").alias("comments"),
        F.col("p.issue.user.login").alias("author_login"),
        F.col("p.issue.author_association").alias("author_association"),
        F.transform("p.issue.labels", lambda x: x["name"]).alias("labels"),
        ts("p.issue.created_at").alias("issue_created_at"),
        ts("p.issue.closed_at").alias("issue_closed_at"),
        F.get_json_object("repo_json", "$.id").cast("bigint").alias("repo_id"),
    )


def _repo_meta_cols(prefix: str):
    return [
        F.col(f"{prefix}.id").alias("repo_id"),
        F.col(f"{prefix}.full_name").alias("repo_full_name"),
        F.col(f"{prefix}.owner.login").alias("owner_login"),
        F.col(f"{prefix}.owner.type").alias("owner_type"),
        F.substring(f"{prefix}.description", 1, 500).alias("description"),
        F.col(f"{prefix}.fork").alias("is_fork"),
        F.col(f"{prefix}.language").alias("language"),
        F.col(f"{prefix}.default_branch").alias("default_branch"),
        F.col(f"{prefix}.license.key").alias("license_key"),
        F.col(f"{prefix}.stargazers_count").alias("stargazers_count"),
        F.col(f"{prefix}.forks_count").alias("forks_count"),
        F.col(f"{prefix}.open_issues_count").alias("open_issues_count"),
        ts(f"{prefix}.created_at").alias("repo_created_at"),
    ]


def transform_repo_metadata(bronze: DataFrame) -> DataFrame:
    """SÃ³ PullRequestEvent e ForkEvent trazem o objeto completo do repositÃ³rio."""
    pr = bronze.filter(F.col("event_type") == "PullRequestEvent").withColumn(
        "p", F.from_json("payload_json", schemas.PULL_REQUEST_PAYLOAD)
    )
    fork = bronze.filter(F.col("event_type") == "ForkEvent").withColumn(
        "p", F.from_json("payload_json", schemas.FORK_PAYLOAD)
    )
    observed = ts("created_at").alias("observed_at")
    eid = F.col("event_id").cast("bigint").alias("event_id")
    parts = [
        pr.select(eid, observed, F.lit("pr_base").alias("source"), *_repo_meta_cols("p.pull_request.base.repo")),
        pr.select(eid, observed, F.lit("pr_head").alias("source"), *_repo_meta_cols("p.pull_request.head.repo")),
        fork.select(eid, observed, F.lit("forkee").alias("source"), *_repo_meta_cols("p.forkee")),
    ]
    out = parts[0]
    for df in parts[1:]:
        out = out.unionByName(df)
    return out.filter(F.col("repo_id").isNotNull())


def _write(df: DataFrame, target: Path) -> int:
    df = df.cache()
    rows = df.count()
    df.coalesce(1).write.mode("overwrite").parquet(str(target))
    df.unpersist()
    for junk in target.glob(".*.crc"):
        junk.unlink()
    return rows


def run(batch: Batch, settings: Settings, spark: SparkSession | None = None, allow_shrink: bool = False) -> dict:
    source = batch.bronze_dir(settings)
    if not any(source.glob("*.parquet")):
        raise FileNotFoundError(f"bronze vazia para o lote {batch.batch_id}: {source}")

    own_session = spark is None
    spark = spark or build_session()
    staging_root = guard.staging_dir(settings.data_root, "silver", batch.partition)
    try:
        # Sem cache de propósito: cada tabela filtra por event_type e o Parquet
        # empurra esse filtro para a leitura, então reler sai mais barato que
        # manter 260 mil payloads no heap.
        bronze = spark.read.parquet(str(source))  # arquivos com prefixo _ (manifesto) são ignorados
        bronze_rows = bronze.count()
        outputs = {
            "events": transform_events(bronze),
            "push_commits": transform_push_commits(bronze),
            "pull_requests": transform_pull_requests(bronze),
            "issues": transform_issues(bronze),
            "repo_metadata": transform_repo_metadata(bronze),
        }
        assert set(outputs) == set(SILVER_TABLES)
        counts = {name: _write(df, staging_root / name) for name, df in outputs.items()}
    finally:
        if own_session:
            spark.stop()

    manifest = settings.silver_root / "_manifests" / f"{batch.batch_id}.json"
    guard.check_not_shrinking(
        "silver",
        batch.partition,
        counts["events"],
        guard.previous_count(manifest, ("silver_rows", "events")),
        allow_shrink=allow_shrink,
    )
    for name in SILVER_TABLES:
        guard.promote(staging_root / name, batch.silver_dir(settings, name))

    stats = {"batch_id": batch.batch_id, "bronze_rows": bronze_rows, "silver_rows": counts}
    manifest.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_text(json.dumps(stats, indent=2))
    log.info("silver ok: %s", counts)
    return stats
