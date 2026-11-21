# Tabelas

Print de cada tabela com descrição, schema, volume e uma amostra real, gerado por
`scripts/gerar_prints.py` a partir do warehouse carregado com as horas 15h, 16h e 17h UTC de 15/01/2024.

## Bronze

### `bronze.gharchive_events`

Evento bruto como veio do GH Archive. Blocos actor/repo/org/payload preservados como texto JSON. Linhas inválidas vão para data/bronze/_rejected com o motivo.

Engine: Apache Beam. Grão: 1 linha válida do arquivo .json.gz. Linhas: 785.389.

![bronze.gharchive_events](img/tabelas/bronze.gharchive_events.png)

## Silver

### `silver.events`

Eventos tipados e deduplicados, com ator, repositório e organização achatados.

Engine: PySpark. Grão: 1 evento (event_id único). Linhas: 785.389.

![silver.events](img/tabelas/silver.events.png)

### `silver.push_commits`

Commits de cada push. O e-mail do autor é pseudonimizado (sha256). A lista de commits do GH Archive vem truncada em 20 por push; o total real está em push_size.

Engine: PySpark. Grão: 1 commit dentro de um PushEvent. Linhas: 699.670.

![silver.push_commits](img/tabelas/silver.push_commits.png)

### `silver.pull_requests`

Ações sobre pull requests com medidas de tamanho e datas do PR.

Engine: PySpark. Grão: 1 PullRequestEvent. Linhas: 52.606.

![silver.pull_requests](img/tabelas/silver.pull_requests.png)

### `silver.issues`

Ações sobre issues (abertura, fechamento, rótulos).

Engine: PySpark. Grão: 1 IssuesEvent. Linhas: 11.950.

![silver.issues](img/tabelas/silver.issues.png)

### `silver.repo_metadata`

Atributos completos de repositório, que só aparecem nesses eventos. Fonte do SCD2 de dim_repo.

Engine: PySpark. Grão: 1 observação de repositório em PR (base/head) ou fork. Linhas: 111.794.

![silver.repo_metadata](img/tabelas/silver.repo_metadata.png)

## Gold

### `gold.dim_date`

Calendário com atributos em português. Chave AAAAMMDD.

Engine: DuckDB. Grão: 1 dia. Linhas: 366.

![gold.dim_date](img/tabelas/gold.dim_date.png)

### `gold.dim_event_type`

Catálogo dos tipos de evento do GitHub agrupados por família.

Engine: DuckDB. Grão: 1 tipo de evento. Linhas: 18.

![gold.dim_event_type](img/tabelas/gold.dim_event_type.png)

### `gold.dim_actor`

Dimensão de atores em SCD tipo 2. Nova versão quando login, display_login ou avatar mudam.

Engine: DuckDB. Grão: 1 versão de um usuário/bot (SCD2). Linhas: 151.619.

![gold.dim_actor](img/tabelas/gold.dim_actor.png)

### `gold.dim_repo`

Dimensão de repositórios em SCD tipo 2. Versiona nome, dono, linguagem, descrição, branch padrão, fork e licença.

Engine: DuckDB. Grão: 1 versão de um repositório (SCD2). Linhas: 198.754.

![gold.dim_repo](img/tabelas/gold.dim_repo.png)

### `gold.fact_event`

Fato central: todo evento do GitHub com chaves para as dimensões vigentes no instante do evento.

Engine: DuckDB. Grão: 1 evento. Linhas: 785.389.

![gold.fact_event](img/tabelas/gold.fact_event.png)

### `gold.fact_push`

Pushes com quantidade de commits e indicação de branch padrão.

Engine: DuckDB. Grão: 1 PushEvent. Linhas: 505.805.

![gold.fact_push](img/tabelas/gold.fact_push.png)

### `gold.fact_pull_request`

Ações de pull request com medidas de tamanho e tempo até o fechamento.

Engine: DuckDB. Grão: 1 ação em pull request. Linhas: 52.606.

![gold.fact_pull_request](img/tabelas/gold.fact_pull_request.png)

## Diamond

### `diamond.platform_hourly_kpi`

Indicadores de saúde da plataforma por hora.

Engine: DuckDB. Grão: 1 hora. Linhas: 3.

![diamond.platform_hourly_kpi](img/tabelas/diamond.platform_hourly_kpi.png)

### `diamond.repo_daily_scorecard`

Ranking diário de engajamento. Score = ln(1+commits) + 2*PRs abertos + 4*PRs mergeados + 1,5*issues abertas + 3*estrelas + 3,5*forks + 2,5*contribuidores humanos.

Engine: DuckDB. Grão: 1 repositório por dia. Linhas: 188.148.

![diamond.repo_daily_scorecard](img/tabelas/diamond.repo_daily_scorecard.png)

### `diamond.language_hourly_trend`

Atividade de pull requests por linguagem, usando a linguagem vigente (SCD2) no momento do evento.

Engine: DuckDB. Grão: 1 linguagem por hora. Linhas: 430.

![diamond.language_hourly_trend](img/tabelas/diamond.language_hourly_trend.png)

### `diamond.contributor_profile`

Perfil acumulado de cada ator com segmentação: automacao, core, regular, casual.

Engine: DuckDB. Grão: 1 contribuidor. Linhas: 151.610.

![diamond.contributor_profile](img/tabelas/diamond.contributor_profile.png)

## Etl

### `etl.batch`

Controle de lotes com evidências de origem (URL, SHA-256, bytes) e contagens por camada.

Engine: DuckDB. Grão: 1 hora processada. Linhas: 3.

![etl.batch](img/tabelas/etl.batch.png)

### `etl.procedure_run`

Histórico de execuções com métricas e duração.

Engine: DuckDB. Grão: 1 execução de procedure. Linhas: 40.

![etl.procedure_run](img/tabelas/etl.procedure_run.png)

### `etl.dq_result`

Resultado dos checks de qualidade com amostra das falhas.

Engine: DuckDB. Grão: 1 check por lote. Linhas: 62.

![etl.dq_result](img/tabelas/etl.dq_result.png)
