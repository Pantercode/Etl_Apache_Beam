"""
### GH Archive - arquitetura medalhão

Processa **uma hora** do [GH Archive](https://www.gharchive.org/) por execução.

| etapa    | engine        | saída                                              |
|----------|---------------|----------------------------------------------------|
| landing  | requests      | `data/landing/.../AAAA-MM-DD-H.json.gz` + manifesto |
| bronze   | Apache Beam   | Parquet bruto + dead-letter                        |
| silver   | PySpark       | 5 tabelas Parquet tipadas e deduplicadas           |
| gold     | DuckDB        | estrela com `dim_actor` e `dim_repo` em SCD2        |
| diamond  | DuckDB        | KPIs, ranking, tendências e perfis                 |

Cada camada termina com um *quality gate*: check com severidade `error`
derruba a execução antes de a camada seguinte ler dado ruim.

**Rodar uma hora específica:** Trigger DAG com o parâmetro `hour`
(ex.: `2024-01-15-15`). Sem o parâmetro, a hora processada é o início do
intervalo agendado.

**Backfill / histórico SCD2:** as horas precisam entrar em ordem cronológica.
A DAG roda uma execução por vez (`max_active_runs=1`) e as tasks de dimensão
usam `depends_on_past`.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, TaskGroup, get_current_context, task

from gharchive.procedures import LAYERS

ETL = "$ETL_PYTHON -m gharchive"
HOUR = "{{ ti.xcom_pull(task_ids='resolve_hour') }}"
SCD2_PROCEDURES = {"sp_scd2_dim_actor", "sp_scd2_dim_repo"}

default_args = {
    "owner": "engenharia-de-dados",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def warehouse_task(task_id: str, command: str, **kwargs) -> BashOperator:
    """Toda escrita no DuckDB passa pelo pool de 1 slot: o arquivo aceita um único escritor."""
    return BashOperator(
        task_id=task_id,
        bash_command=f"{ETL} {command} --hour {HOUR}",
        pool="duckdb_writer",
        append_env=True,
        **kwargs,
    )


with DAG(
    dag_id="gharchive_medallion",
    description="GH Archive horário: Beam -> Spark -> DuckDB (bronze, silver, gold, diamond)",
    doc_md=__doc__,
    schedule="@hourly",
    start_date=datetime(2024, 1, 15, 15),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "hour": Param(
            None,
            type=["null", "string"],
            pattern=r"^\d{4}-\d{2}-\d{2}-\d{1,2}$",
            description="Hora do GH Archive (AAAA-MM-DD-H). Vazio = intervalo agendado.",
        )
    },
    tags=["gharchive", "medallion", "beam", "spark", "duckdb"],
) as dag:

    @task
    def resolve_hour() -> str:
        """Define qual hora do GH Archive este run processa."""
        ctx = get_current_context()
        if ctx["params"].get("hour"):
            return ctx["params"]["hour"]
        start = ctx.get("data_interval_start") or ctx.get("logical_date")
        if start is None:
            raise ValueError("run manual sem intervalo: informe o parâmetro 'hour'")
        return f"{start:%Y-%m-%d}-{start.hour}"

    hour = resolve_hour()

    extract = BashOperator(
        task_id="landing_download",
        bash_command=f"{ETL} extract --hour {HOUR}",
        # O GH Archive publica cada hora com atraso; 404 é esperado nas primeiras tentativas.
        retries=4,
        retry_delay=timedelta(minutes=10),
        append_env=True,
        doc_md="Baixa o `.json.gz` da hora, valida o gzip e grava manifesto com SHA-256.",
    )

    bronze = BashOperator(
        task_id="bronze_beam",
        bash_command=f"{ETL} bronze --hour {HOUR} -- --runner=DirectRunner "
        "--direct_running_mode=multi_processing --direct_num_workers=2",
        append_env=True,
        execution_timeout=timedelta(minutes=30),
        doc_md="Apache Beam: valida cada linha, grava Parquet bruto e manda o resto para a dead-letter.",
    )

    silver = BashOperator(
        task_id="silver_spark",
        bash_command=f"{ETL} silver --hour {HOUR}",
        append_env=True,
        execution_timeout=timedelta(minutes=30),
        doc_md="PySpark: schema explícito, deduplicação por `event_id`, achatamento dos payloads.",
    )

    register = warehouse_task(
        "register_batch",
        "register",
        doc_md="Consolida manifestos em `etl.batch` e atualiza as views `silver.*` do DuckDB.",
    )
    dq_silver = warehouse_task("quality_silver", "quality silver")

    with TaskGroup("gold", tooltip="Modelo dimensional com SCD2") as gold:
        previous = None
        for proc in LAYERS["gold"]:
            t = warehouse_task(
                proc,
                f"procedure gold.{proc}",
                depends_on_past=proc in SCD2_PROCEDURES,
            )
            if previous:
                previous >> t
            previous = t
    dq_gold = warehouse_task("quality_gold", "quality gold")

    with TaskGroup("diamond", tooltip="Produtos de dados") as diamond:
        for proc in LAYERS["diamond"]:
            warehouse_task(proc, f"procedure diamond.{proc}")
    dq_diamond = warehouse_task("quality_diamond", "quality diamond")

    close_ok = BashOperator(
        task_id="close_batch_success",
        bash_command=f"{ETL} close --hour {HOUR} --status success",
        pool="duckdb_writer",
        append_env=True,
    )
    close_failed = BashOperator(
        task_id="close_batch_failed",
        bash_command=f"{ETL} close --hour {HOUR} --status failed",
        pool="duckdb_writer",
        append_env=True,
        trigger_rule="one_failed",
    )

    hour >> extract >> bronze >> silver >> register >> dq_silver >> gold >> dq_gold
    dq_gold >> diamond >> dq_diamond >> close_ok
    [extract, bronze, silver, register, dq_silver, gold, dq_gold, diamond, dq_diamond] >> close_failed
