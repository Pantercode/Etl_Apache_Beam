
# GH Archive Medallion

Pipeline de dados sobre os eventos públicos do GitHub ([GH Archive](https://www.gharchive.org/)) em arquitetura medalhão até a camada **diamond**. A bronze usa **Apache Beam**, a silver usa **PySpark**, e a gold e a diamond rodam no **DuckDB** com procedures, dimensões **SCD tipo 2** e quality gates. A orquestração é do **Airflow 3**, a infraestrutura é provisionada por **Terraform** com esteira **CI/CD**, e um assistente **RAG** (Gemini) responde perguntas sobre os dados e sobre o próprio projeto.

```text
 data.gharchive.org ─► landing ─► bronze ─────► silver ─────► gold ─────────► diamond ─► assistente RAG
                       requests   Apache Beam   PySpark       DuckDB          DuckDB      Gemini
                       SHA-256    dead-letter   5 tabelas     estrela + SCD2  KPIs        texto-para-SQL
                                                tipadas       procedures      rankings    + docs citadas
```

## Resultado da carga de 15/01/2024, 15h às 17h UTC

| hora | eventos | atores | repositórios | bots | commits | PRs abertos | PRs mergeados | taxa de merge |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 15h | 266.871 | 66.129 | 81.767 | 15,05% | 679.685 | 9.392 | 6.896 | 78,4% |
| 16h | 264.379 | 63.494 | 79.559 | 14,87% | 637.602 | 9.257 | 6.421 | 77,3% |
| 17h | 254.139 | 58.168 | 74.552 | 15,59% | 562.175 | 8.789 | 5.899 | 75,2% |

- 785.389 eventos reconciliados da bronze até a diamond, com 0 linhas rejeitadas e 0 chaves no membro desconhecido.
- SCD2 com histórico real: 3.348 repositórios e 8 atores ganharam mais de uma versão em 3 horas (renomeações, troca de linguagem, metadado descoberto).
- Top 3 do dia em engajamento: `DataTalksClub/data-engineering-zoomcamp`, `maybe-finance/maybe` e `vanna-ai/vanna`.
- Todos os quality gates passaram nas 3 horas.

![dim_repo em SCD2](docs/img/tabelas/gold.dim_repo.png)

O print acima é da `gold.dim_repo` com repositórios que mudaram dentro do período: `Alpha-Archives/laravel-localization` foi transferido para `alphaolomi` e `hbelmiro/demos` passou de Python para Java. Os prints de **todas** as tabelas estão em [docs/tabelas.md](docs/tabelas.md).

## Camadas

| camada | engine | o que entrega |
| --- | --- | --- |
| landing | requests | `.json.gz` da hora + manifesto com bytes e SHA-256; download atômico com retry |
| bronze | Apache Beam | Parquet bruto, 1 linha por evento válido; dead-letter em JSONL com o motivo |
| silver | PySpark | `events`, `push_commits`, `pull_requests`, `issues`, `repo_metadata`, com schema explícito, deduplicação e e-mail pseudonimizado |
| gold | DuckDB | `dim_actor` e `dim_repo` (SCD2), `dim_date`, `dim_event_type`, `fact_event`, `fact_push`, `fact_pull_request` |
| diamond | DuckDB | `platform_hourly_kpi`, `repo_daily_scorecard`, `language_hourly_trend`, `contributor_profile` |

Detalhes em [docs/arquitetura.md](docs/arquitetura.md) e [docs/modelo_de_dados.md](docs/modelo_de_dados.md).

### Procedures no DuckDB

O DuckDB não tem stored procedures. Aqui cada procedure é um `.sql` versionado em [sql/procedures/](sql/procedures/), executado pelo runner dentro de uma transação. Os parâmetros chegam por `SET VARIABLE` e cada execução é registrada em `etl.procedure_run` com as métricas que o próprio script devolve.

```text
gold     sp_load_dim_date → sp_scd2_dim_actor → sp_scd2_dim_repo
         → sp_load_fact_event → sp_load_fact_push → sp_load_fact_pull_request
diamond  sp_build_platform_hourly_kpi, sp_build_repo_daily_scorecard,
         sp_build_language_hourly_trend, sp_build_contributor_profile
```

### SCD2 que aceita hora fora de ordem

Cada lote grava uma observação por entidade, e a linha do tempo das entidades tocadas é remontada a partir das observações. Isso torna a dimensão idempotente e **independente da ordem de carga**: se 10/11 falhou e 11/11 a 30/11 já rodaram, carregar 10/11 depois encaixa as versões no meio do histórico, preserva as chaves existentes e re-aponta os fatos afetados. Nenhuma outra hora é reprocessada.

Prova sobre os dados reais ([scripts/verificar_carga_fora_de_ordem.py](scripts/verificar_carga_fora_de_ordem.py)):

```text
A (em ordem): 2024-01-15-15 -> 2024-01-15-16 -> 2024-01-15-17
B (lacuna 2024-01-15-16 preenchida por último): 2024-01-15-15 -> 2024-01-15-17
  lacunas detectadas antes do backfill: ['2024-01-15-16']
  OK  dim_actor                linhas=  151619  só_em_A=0  só_em_B=0
  OK  dim_repo                 linhas=  198754  só_em_A=0  só_em_B=0
  OK  fact_event               linhas=  785389  só_em_A=0  só_em_B=0
  OK  fact_push                linhas=  505805  só_em_A=0  só_em_B=0
  OK  platform_hourly_kpi      linhas=       3  só_em_A=0  só_em_B=0
  OK  repo_daily_scorecard     linhas=  188148  só_em_A=0  só_em_B=0
  OK  language_hourly_trend    linhas=     430  só_em_A=0  só_em_B=0
  OK  contributor_profile      linhas=  151610  só_em_A=0  só_em_B=0
  fatos de outras horas re-apontados ao preencher a lacuna: 61816
RESULTADO: idêntico
```

## Falhas e dados faltantes

| regra | como funciona | evidência |
| --- | --- | --- |
| carga incompleta não substitui a publicada | bronze e silver gravam em staging; a promoção é recusada se a nova contagem for menor | origem truncada em 100 mil linhas recusada com `IncompleteBatchError`, parquet publicado intacto |
| gold protegida | gate `silver/05_nao_encolhe_em_relacao_a_gold` para o lote antes da gold | silver reduzida bloqueada; `fact_event` da hora continuou com 266.871 |
| só o que falta é processado | `gharchive gaps` e `gharchive backfill`; DAG `gharchive_gap_backfill` | lacuna de 16h detectada e carregada sozinha |
| lote bom não vira "falha" | reprocessamento que falha não rebaixa um lote `success` | teste `test_falha_em_reprocessamento_nao_rebaixa_lote_publicado` |

Operação completa em [docs/operacao.md](docs/operacao.md).

## Assistente RAG

O assistente responde perguntas sobre os dados e sobre o projeto:

- **Recuperação híbrida.** BM25 (bom para nomes exatos como `sp_scd2_dim_repo`) e embeddings Gemini, fundidos por Reciprocal Rank Fusion e reordenados pelo próprio modelo.
- **Números nunca saem da memória do modelo.** Perguntas de dados geram uma consulta SQL, que roda em conexão somente leitura, com validação de instrução única `SELECT`, bloqueio de funções de arquivo, limite de linhas e timeout. A consulta se autocorrige até 2 vezes.
- **Corpus.** Documentação, SQL, código Python, DAGs, Terraform, CI/CD e um catálogo com estatísticas reais de cada tabela.
- **Resiliência.** Timeout HTTP, controle de cota de embeddings e fallback de modelo (`gemini-3.5-flash` e depois `gemini-3.1-flash-lite`).

**Validação: mínimo exigido de 80% de acurácia** (`python -m assistant eval` falha abaixo disso; o CD usa o mesmo gate).

| métrica | resultado |
| --- | --- |
| acurácia geral (23 perguntas) | **100%** (mínimo exigido: 80%) |
| perguntas de dados, gabarito calculado por SQL no warehouse | 13/13 |
| perguntas sobre o projeto, avaliadas por juiz contra referência | 10/10 |
| recall das fontes esperadas | 100% |
| latência mediana | 5,2 s por pergunta |

O golden set ([src/assistant/eval/golden.json](src/assistant/eval/golden.json)) é pequeno e foi escrito junto com o projeto. Ele serve como teste de regressão e gate de deploy, mas não prova que o assistente é infalível. Novas perguntas devem entrar nele sempre que alguém encontrar uma resposta errada.

Relatório completo em [docs/validacao_rag.md](docs/validacao_rag.md). A interface web traz o chat no topo e, embaixo, a documentação visual de cada etapa com o print, os dados ao vivo e o dicionário de cada tabela.

![assistente e documentação por etapa](docs/img/assistente_documentacao.png)

## Airflow

![DAG gharchive_medallion](docs/img/airflow_dag.png)

`resolve_hour → landing_download → bronze_beam → silver_spark → register_batch → quality_silver → gold (6 procedures) → quality_gold → diamond (4 procedures) → quality_diamond → close_batch_success`, com `close_batch_failed` disparando se qualquer etapa falhar. As tasks que escrevem no DuckDB compartilham o pool `duckdb_writer` de 1 slot.

## Como rodar

Pré-requisitos: Docker com 8 GB de memória disponíveis.

```bash
cp .env.example .env            # preencher GEMINI_API_KEY
docker compose build
docker compose up -d
```

- Airflow: http://localhost:8080. Ative a DAG `gharchive_medallion` e dispare com o parâmetro `hour` = `2024-01-15-15`.
- Assistente: http://localhost:8501.

Sem Airflow, direto pela CLI:

```bash
docker compose run --rm --entrypoint /opt/etl-venv/bin/python airflow-scheduler -m gharchive run --hour 2024-01-15-15
docker compose run --rm --entrypoint /opt/etl-venv/bin/python airflow-scheduler -m gharchive backfill --from 2024-01-15-15 --to 2024-01-15-17
docker compose run --rm --entrypoint /opt/etl-venv/bin/python airflow-scheduler -m assistant index
docker compose run --rm --entrypoint /opt/etl-venv/bin/python airflow-scheduler -m assistant eval
```

| comando | o que faz |
| --- | --- |
| `gharchive extract/bronze/silver --hour H` | uma etapa isolada |
| `gharchive layer <gold ou diamond> --hour H` | todas as procedures da camada |
| `gharchive procedure gold.sp_scd2_dim_repo --hour H` | uma procedure |
| `gharchive quality <silver, gold ou diamond> --hour H` | quality gate da camada |
| `gharchive gaps` / `gharchive backfill` | lacunas e recuperação |
| `assistant index` / `ask "..."` / `eval` | índice, pergunta e validação do RAG |

## Infraestrutura e CI/CD

Terraform em [terraform/](terraform/) provisiona no GCP um bucket por camada com regras de retenção, o Secret Manager para a chave do Gemini, o Artifact Registry e as service accounts, com Workload Identity Federation para o GitHub Actions. Não há chave de service account guardada no repositório.

| workflow | etapas |
| --- | --- |
| [ci.yml](.github/workflows/ci.yml) | ruff, pytest (inclui procedures SCD2 no DuckDB), build da imagem, import das DAGs, pipeline ponta a ponta em amostra, `terraform fmt/validate` |
| [cd.yml](.github/workflows/cd.yml) | `terraform plan/apply`, push da imagem, gate de 80% do RAG sobre 3 horas reais |

Detalhes em [docs/infraestrutura.md](docs/infraestrutura.md).

## Estrutura

```text
dags/                 DAG horária e DAG de lacunas
src/gharchive/        extract, bronze (Beam), silver (Spark), runner DuckDB, guard, catálogo, CLI
src/assistant/        RAG: corpus, BM25, índice, retriever, texto-para-SQL, avaliação, app Streamlit
sql/ddl               schemas e tabelas (migrações versionadas)
sql/macros            hash SCD2, classificação de bots, engagement score
sql/procedures        gold e diamond
sql/quality           checks por camada
terraform/            módulos storage, secrets, registry, identity + ambiente dev
.github/workflows/    CI e CD
scripts/              prova de carga fora de ordem, geração dos prints
tests/                29 testes: parsing, guard, SCD2 no DuckDB, assistente offline
docs/                 arquitetura, modelo de dados, operação, infraestrutura, tabelas, validação do RAG
```
