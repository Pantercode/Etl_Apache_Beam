# Operação

## Procedures no DuckDB

O DuckDB não tem stored procedures. O projeto usa o padrão de ferramentas como dbt e sqlmesh, só que sem o framework:

- cada procedure é um arquivo `.sql` versionado em `sql/procedures/<camada>/`;
- parâmetros chegam por `SET VARIABLE` e são lidos com `getvariable('batch_id')` e `getvariable('batch_hour_start')`;
- o runner (`src/gharchive/warehouse.py`) abre a transação, executa o script inteiro e faz `COMMIT`. Qualquer erro gera `ROLLBACK`, e o lote não fica pela metade naquela procedure;
- a última instrução de cada script é um `SELECT` de métricas, gravado em `etl.procedure_run` com status e duração;
- a silver do lote é exposta como views temporárias `src_events`, `src_push_commits` etc., então a procedure não conhece caminho de arquivo.

```bash
python -m gharchive procedure gold.sp_scd2_dim_repo --hour 2024-01-15-15
python -m gharchive layer diamond --hour 2024-01-15-15
```

## Quality gates

Cada check em `sql/quality/<camada>/` é um `SELECT` que devolve as linhas com problema. O cabeçalho define a severidade:

```sql
-- severity: error
-- description: Cada event_id aparece uma única vez na silver do lote.
```

`error` derruba a task e impede a camada seguinte. `warn` só registra. Todo resultado vai para `etl.dq_result` com até 5 linhas de amostra.

| camada | check | severidade |
| --- | --- | --- |
| silver | `event_id` único | error |
| silver | eventos dentro da hora do arquivo | warn |
| silver | bronze reconciliada com silver | error |
| silver | tipos de evento conhecidos | warn |
| silver | nova carga não encolhe em relação à gold | error |
| gold | toda a silver chegou em `fact_event` | error |
| gold | exatamente uma versão corrente por chave no SCD2 | error |
| gold | versões SCD2 sem sobreposição e sem buraco | error |
| gold | menos de 0,1% em membro desconhecido | warn |
| gold | `PushEvent` reconciliado com `fact_push` | error |
| diamond | KPI horário bate com a gold | error |
| diamond | ranking diário contínuo de 1 a N | error |
| diamond | taxas entre 0 e 1 | error |

## Falhas, lacunas e dado incompleto

Três regras garantem que uma falha nunca troque dado bom por dado ruim e que só o que falta seja processado.

### 1. Carga incompleta não substitui carga publicada

Bronze e silver gravam primeiro em `data/_staging/`. A promoção para o caminho final (`src/gharchive/guard.py`) compara a contagem nova com a do manifesto já publicado. Se a nova tiver menos linhas, a promoção é recusada com `IncompleteBatchError`, o staging é descartado e a partição anterior continua intacta. O caso típico é reprocessar uma hora com o arquivo de origem truncado.

Na gold, o check `silver/05_nao_encolhe_em_relacao_a_gold` faz o mesmo: se a silver de uma hora já carregada tiver menos eventos do que a gold tem, o lote para antes de qualquer procedure da gold rodar.

Quando a redução é intencional (correção de duplicidade, por exemplo), use `--allow-shrink` na bronze ou na silver. A tolerância padrão é zero e pode ser ajustada por `GHA_SHRINK_TOLERANCE`.

Um lote que já estava `success` em `etl.batch` não é rebaixado para `failed` quando um reprocessamento falha. O dado publicado continua válido, e a falha fica registrada em `etl.procedure_run` e `etl.dq_result`.

### 2. Lacunas são detectadas e só elas são processadas

```bash
python -m gharchive gaps                                      # buracos entre o 1º e o último lote
python -m gharchive gaps --from 2024-11-01-0 --to 2024-11-30-23
python -m gharchive backfill --from 2024-11-01-0 --to 2024-11-30-23
```

`gaps` lista as horas do intervalo que não têm lote `success`: horas que nunca rodaram, que falharam ou que ficaram como `running`. `backfill` processa só essas, em ordem cronológica. Uma hora que falha não impede as demais, e o comando sai com erro no fim listando o que falhou.

No Airflow, a DAG `gharchive_gap_backfill` faz o mesmo todo dia às 06h UTC, ou sob demanda com os parâmetros `from` e `to`. Cada hora faltante vira uma task mapeada.

### 3. Hora antiga entra no meio do histórico sem reprocessar as outras

Cenário: outubro e novembro rodaram, mas 10/11 falhou. O backfill carrega só as 24 horas de 10/11. O SCD2 por observação (ver [modelo_de_dados.md](modelo_de_dados.md)) remonta a linha do tempo das entidades afetadas, mantém as chaves que já existiam e re-aponta os fatos de 11/11 em diante que passaram a cair em outra versão. O diamond recalcula as horas marcadas em `etl.dirty_hour`.

Prova executável sobre dados reais:

```bash
python scripts/verificar_carga_fora_de_ordem.py 2024-01-15-15 2024-01-15-16 2024-01-15-17
```

O script monta um warehouse carregando 15h, 16h e 17h em ordem e outro carregando 15h, 17h e por fim 16h. Depois compara dimensões, fatos e diamond linha a linha. Resultado com as horas de 15/01/2024: idêntico em todas as tabelas, com 61.816 fatos de 17h re-apontados quando a lacuna de 16h foi preenchida.

## Reprocessamento

| situação | comando |
| --- | --- |
| refazer uma hora inteira | `python -m gharchive run --hour 2024-01-15-15` |
| refazer só a gold de uma hora | `python -m gharchive layer gold --hour 2024-01-15-15` |
| refazer uma procedure | `python -m gharchive procedure gold.sp_load_fact_push --hour ...` |
| forçar novo download | `python -m gharchive extract --hour ... --force` |

Todas as etapas são idempotentes: a mesma hora processada duas vezes produz o mesmo resultado.

## Airflow

| DAG | agenda | papel |
| --- | --- | --- |
| `gharchive_medallion` | `@hourly` | processa a hora do intervalo, ou a hora informada no parâmetro `hour` |
| `gharchive_gap_backfill` | `0 6 * * *` | detecta e processa lacunas |

A DAG horária roda uma execução por vez (`max_active_runs=1`). O download tem 4 tentativas com 10 minutos de intervalo porque o GH Archive publica cada hora com atraso. Se qualquer task falhar, `close_batch_failed` marca o lote.

## Execução local sem Airflow

```bash
docker compose build
docker compose run --rm --entrypoint /opt/etl-venv/bin/python airflow-scheduler \
    -m gharchive run --hour 2024-01-15-15
```
