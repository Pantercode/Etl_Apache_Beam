"""
### GH Archive - recuperação de lacunas

Encontra horas que **não rodaram ou falharam** e processa **somente elas**.

Exemplo: outubro e novembro rodaram, mas 10/11 falhou. Esta DAG detecta
10/11 00h-23h como lacuna e carrega essas 24 horas. Nenhuma outra hora é
reprocessada, e o resultado final é idêntico ao de uma carga em ordem,
porque as dimensões SCD2 são remontadas a partir das observações de cada
lote (ver `sql/procedures/gold/sp_scd2_dim_actor.sql`).

Garantias que valem para cada hora processada aqui:

* partição bronze/silver só é substituída se a nova não tiver menos linhas
  (`gharchive.guard`)
* o gate `silver/05_nao_encolhe_em_relacao_a_gold` impede que uma carga menor
  sobrescreva o que já está na gold
* falha em uma hora não impede as demais; cada uma vira uma task mapeada

Parâmetros opcionais `from`/`to` (AAAA-MM-DD-H). Sem eles, o intervalo vai do
primeiro ao último lote registrado em `etl.batch`.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, task

ETL = "$ETL_PYTHON -m gharchive"
HOUR_PATTERN = r"^\d{4}-\d{2}-\d{2}-\d{1,2}$"

with DAG(
    dag_id="gharchive_gap_backfill",
    description="Detecta horas faltantes do GH Archive e processa só elas",
    doc_md=__doc__,
    schedule="0 6 * * *",
    start_date=datetime(2024, 1, 15),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "engenharia-de-dados", "retries": 1, "retry_delay": timedelta(minutes=5)},
    params={
        "from": Param(None, type=["null", "string"], pattern=HOUR_PATTERN),
        "to": Param(None, type=["null", "string"], pattern=HOUR_PATTERN),
    },
    tags=["gharchive", "backfill", "operacao"],
) as dag:
    detect = BashOperator(
        task_id="detect_gaps",
        bash_command=(
            f"{ETL} gaps --json"
            "{% if params['from'] %} --from {{ params['from'] }}{% endif %}"
            "{% if params['to'] %} --to {{ params['to'] }}{% endif %}"
            " | tail -n 1"
        ),
        pool="duckdb_writer",
        append_env=True,
        do_xcom_push=True,
    )

    @task
    def plan(raw: str) -> list[str]:
        hours = json.loads(raw or "[]")
        print(f"{len(hours)} hora(s) a recuperar: {hours}")
        return [f"{ETL} run --hour {h}" for h in hours]

    BashOperator.partial(
        task_id="process_gap_hour",
        pool="duckdb_writer",
        append_env=True,
        # Uma hora por vez e em ordem: o DuckDB tem um único escritor.
        max_active_tis_per_dag=1,
        execution_timeout=timedelta(hours=1),
    ).expand(bash_command=plan(detect.output))
