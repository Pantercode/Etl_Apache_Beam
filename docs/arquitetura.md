# Arquitetura

## Visão geral

O pipeline processa o [GH Archive](https://www.gharchive.org/), que publica um arquivo `.json.gz` por hora com todos os eventos públicos do GitHub (cerca de 260 mil eventos e 130 MB compactados por hora em janeiro de 2024). Cada execução trata exatamente uma hora; a hora é a unidade de lote, de idempotência e de reprocessamento.

```text
  data.gharchive.org
         |
         v
  [landing]  requests        .json.gz + manifesto (bytes, SHA-256)
         |
         v
  [bronze]   Apache Beam     Parquet bruto, 1 linha por evento válido
         |                   dead-letter em JSONL para o que não passou
         v
  [silver]   PySpark         5 tabelas tipadas, deduplicadas e achatadas
         |
         v
  [gold]     DuckDB          estrela: 4 dimensões (2 em SCD2) e 3 fatos
         |
         v
  [diamond]  DuckDB          KPIs horários, ranking diário, tendência por
                             linguagem, perfil de contribuidores
```

Tudo é orquestrado pelo Airflow 3 (`dags/gharchive_medallion.py`), e cada camada termina num quality gate que impede a camada seguinte de ler dado ruim.

## Por que três engines

A escolha foi pelo que cada ferramenta faz melhor, não por usar todas.

**Apache Beam na bronze.** A bronze é uma etapa linha a linha: ler, validar, rotear para saída boa ou dead-letter. É o modelo natural do Beam (`ParDo` com saídas marcadas), e o mesmo código roda localmente no DirectRunner e no Dataflow trocando só `--runner` e os caminhos. Os contadores de métricas do Beam (`accepted`, `rejected`) viram o manifesto do lote.

**PySpark na silver.** A silver precisa interpretar payloads JSON grandes e heterogêneos com schema explícito, fazer `explode` dos commits, deduplicar por janela e gravar várias tabelas a partir da mesma entrada. É trabalho de DataFrame, e o Spark escala do `local[4]` para um cluster sem reescrita.

**DuckDB na gold e diamond.** Com a silver já limpa, o volume que chega à gold cabe com folga em um processo. O DuckDB entrega SQL analítico completo (janelas, `QUALIFY`, `ASOF`, structs, `MERGE`), lê Parquet direto e guarda o warehouse num único arquivo. Para o tamanho deste projeto, subir um Postgres ou um warehouse em nuvem seria custo sem benefício.

## Isolamento de dependências

Airflow, Beam e Spark têm árvores de dependência grandes e conflitantes (protobuf, grpcio, pyarrow). A imagem (`docker/Dockerfile`) mantém o Airflow no Python da imagem oficial e instala o pipeline num venv separado em `/opt/etl-venv`. As tasks chamam a CLI do pipeline com `$ETL_PYTHON -m gharchive ...`. A DAG importa apenas `gharchive.procedures`, que não tem dependências, para montar uma task por procedure sem carregar DuckDB ou Spark no parser de DAGs.

## Concorrência no DuckDB

O arquivo DuckDB aceita um único processo escritor. Todas as tasks que escrevem no warehouse usam o pool `duckdb_writer` com 1 slot, criado pelo `airflow-init`. Beam e Spark não tocam no DuckDB e por isso rodam fora do pool. O assistente RAG abre o warehouse em modo somente leitura e guarda o próprio índice em outro arquivo (`data/assistant/index.duckdb`).

## Estrutura do repositório

| caminho | conteúdo |
| --- | --- |
| `dags/` | DAG horária e DAG de recuperação de lacunas |
| `src/gharchive/` | código do pipeline: extract, bronze (Beam), silver (Spark), runner DuckDB, guard, catálogo |
| `src/assistant/` | assistente RAG (Gemini) e interface Streamlit |
| `sql/ddl/` | DDL versionado, aplicado em ordem e registrado em `etl.schema_migration` |
| `sql/macros/` | macros reutilizáveis (hash do SCD2, classificação de bots, score) |
| `sql/procedures/` | procedures da gold e da diamond |
| `sql/quality/` | checks de qualidade por camada |
| `terraform/` | infraestrutura GCP (buckets, Secret Manager, Artifact Registry, identidades) |
| `.github/workflows/` | CI (lint, testes, DAGs, imagem, Terraform) e CD (apply, push, gate do RAG) |
| `scripts/` | utilitários: prova de carga fora de ordem e geração dos prints das tabelas |
| `tests/` | testes unitários e testes das procedures contra DuckDB |
