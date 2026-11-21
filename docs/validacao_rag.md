# Validação do assistente RAG

Gerado automaticamente por `python -m assistant eval` em 2026-11-21T03:27:04+00:00.
Modelo de chat `gemini-3.5-flash` (fallback: gemini-3.5-flash-lite, gemini-3.1-flash-lite), embeddings `gemini-embedding-001`.

| métrica | valor |
|---|---|
| acurácia geral | **100.0%** |
| acurácia em perguntas de dados (gabarito via SQL) | 100.0% |
| acurácia em perguntas sobre o projeto (juiz) | 100.0% |
| recall de fontes esperadas (projeto) | 100.0% |
| latência mediana por pergunta | 5.18 s |

## Casos

| id | resultado | pergunta | esperado | tempo |
|---|---|---|---|---|
| D01 | acerto | Quantos eventos do GitHub foram carregados na gold no total? | 785389 | 30.27s |
| D02 | acerto | Quantos eventos aconteceram às 15h UTC de 15/01/2024? | 266871 | 5.81s |
| D03 | acerto | Qual foi o tipo de evento mais frequente em todo o período carregado? | PushEvent | 5.03s |
| D04 | acerto | Quantos pull requests foram mergeados às 16h de 15/01/2024? | 6421 | 96.94s |
| D05 | acerto | Qual repositório ficou em primeiro lugar no ranking de engajamento de 15/01/2024? | DataTalksClub/data-engineering-zoomcamp | 5.18s |
| D06 | acerto | Qual a participação de bots nos eventos às 17h de 15/01/2024, em porcentagem? | 0.1559 | 33.38s |
| D07 | acerto | Quantos contribuidores estão no segmento core? | 12895 | 5.23s |
| D08 | acerto | Qual linguagem teve mais pull requests abertos no período, desconsiderando repositórios sem metadado ou sem linguagem detectada? | TypeScript | 5.16s |
| D09 | acerto | Quantos repositórios tiveram mais de uma versão na dimensão SCD2 dim_repo? | 3348 | 4.88s |
| D10 | acerto | Quantas linhas foram rejeitadas pela camada bronze em todos os lotes? | 0 | 47.35s |
| D11 | acerto | Quantos commits foram enviados (pushed) às 15h de 15/01/2024? | 679685 | 6.35s |
| D12 | acerto | Quantos repositórios novos foram criados em todo o período carregado? | 26536 | 4.79s |
| D13 | acerto | Todos os checks de qualidade com severidade error passaram no último resultado de cada lote? Quantos falharam? | 2 | 50.35s |
| P01 | acerto | Qual engine processa cada camada do medalhão neste projeto? | referência + juiz | 3.75s |
| P02 | acerto | Como a dim_repo evita criar versões falsas quando o lote só traz o nome do repositório? | referência + juiz | 4.04s |
| P03 | acerto | Se uma hora de novembro não rodou e as seguintes já rodaram, o que acontece quando ela é carregada depois? | referência + juiz | 4.5s |
| P04 | acerto | O que impede que um reprocessamento com menos linhas sobrescreva dados corretos? | referência + juiz | 53.32s |
| P05 | acerto | Por que existe o pool duckdb_writer no Airflow? | referência + juiz | 3.38s |
| P06 | acerto | Como é calculado o engagement_score do scorecard diário de repositórios? | referência + juiz | 3.76s |
| P07 | acerto | O que acontece com uma linha inválida do arquivo do GH Archive na bronze? | referência + juiz | 3.92s |
| P08 | acerto | Onde fica guardada a chave da API do Gemini na infraestrutura de nuvem? | referência + juiz | 36.58s |
| P09 | acerto | Quais etapas a esteira de CI executa em um pull request? | referência + juiz | 4.03s |
| P10 | acerto | Como o e-mail dos autores de commits é tratado na silver? | referência + juiz | 6.6s |

## Respostas

### D01 - Quantos eventos do GitHub foram carregados na gold no total?

No total, foram carregados **785.389** eventos na tabela `gold.fact_event` da camada gold [1, SQL].

```sql
SELECT COUNT(*) AS total_eventos FROM gold.fact_event
```

### D02 - Quantos eventos aconteceram às 15h UTC de 15/01/2024?

Às 15h UTC de 15/01/2024, aconteceram **266.871** eventos [SQL]. 

Essa informação pode ser encontrada na tabela `diamond.platform_hourly_kpi` [2] e também foi verificada no lote de processamento `etl.batch` (`batch_id` `2024011515`) [1].

```sql
SELECT total_events FROM diamond.platform_hourly_kpi WHERE date_key = 20240115 AND hour_of_day = 15
```

### D03 - Qual foi o tipo de evento mais frequente em todo o período carregado?

O tipo de evento mais frequente em todo o período carregado foi o `PushEvent`, com um total de 505.805 ocorrências [SQL]. Os dados são catalogados na tabela `gold.dim_event_type` [1].

```sql
SELECT e.event_type, count(*) AS total FROM gold.fact_event f JOIN gold.dim_event_type e ON f.event_type_key = e.event_type_key WHERE f.event_type_key <> -1 GROUP BY 1 ORDER BY 2 DESC LIMIT 1
```

### D04 - Quantos pull requests foram mergeados às 16h de 15/01/2024?

Às 16h de 15/01/2024, foram mergeados 6.421 pull requests [SQL].

Fontes: [2], [SQL].

```sql
SELECT sum(prs_merged) AS prs_merged FROM diamond.platform_hourly_kpi WHERE date_key = 20240115 AND hour_of_day = 16
```

### D05 - Qual repositório ficou em primeiro lugar no ranking de engajamento de 15/01/2024?

O repositório que ficou em primeiro lugar no ranking de engajamento de 15/01/2024 foi o `DataTalksClub/data-engineering-zoomcamp`, com uma pontuação de engajamento (`engagement_score`) de 2616.0 [SQL]. Esse ranking é calculado na tabela `diamond.repo_daily_scorecard` [1].

```sql
SELECT repo_name, engagement_score FROM diamond.repo_daily_scorecard WHERE date_key = 20240115 AND rank_in_day = 1 LIMIT 1
```

### D06 - Qual a participação de bots nos eventos às 17h de 15/01/2024, em porcentagem?

A participação de bots nos eventos às 17h de 15/01/2024 é de 15,59% (ou `0.1559` na fração de 0 a 1) [1, SQL]. O dado foi obtido na tabela `diamond.platform_hourly_kpi` através da coluna `bot_event_share` [1].

```sql
SELECT bot_event_share * 100 AS bot_event_share_percentage FROM diamond.platform_hourly_kpi WHERE date_key = 20240115 AND hour_of_day = 17
```

### D07 - Quantos contribuidores estão no segmento core?

O número de contribuidores no segmento `core` é de 12.895 [SQL], classificados por terem pelo menos 1 PR mergeado ou 20+ commits na tabela `diamond.contributor_profile` [1, 2].

Fontes: [1], [2], [SQL]

```sql
SELECT COUNT(*) AS core_contributors_count FROM diamond.contributor_profile WHERE contributor_segment = 'core'
```

### D08 - Qual linguagem teve mais pull requests abertos no período, desconsiderando repositórios sem metadado ou sem linguagem detectada?

A linguagem que teve mais pull requests abertos no período (desconsiderando repositórios sem metadado ou sem linguagem detectada) foi o **TypeScript**, com **5.175** pull requests abertos [SQL]. 

Essa informação pode ser encontrada na tabela `diamond.language_hourly_trend` [2].

```sql
SELECT language, sum(prs_opened) AS total_prs_opened FROM diamond.language_hourly_trend WHERE language NOT IN ('sem_metadado', 'nao_detectada') GROUP BY language ORDER BY total_prs_opened DESC LIMIT 1
```

### D09 - Quantos repositórios tiveram mais de uma versão na dimensão SCD2 dim_repo?

O número de repositórios que tiveram mais de uma versão na dimensão SCD2 `gold.dim_repo` é **3,348** [SQL].

Fonte: `gold.dim_repo` [4, SQL].

```sql
SELECT count(*) AS repos_com_mais_de_uma_versao FROM (SELECT repo_id FROM gold.dim_repo WHERE repo_id <> -1 GROUP BY repo_id HAVING count(*) > 1) t
```

### D10 - Quantas linhas foram rejeitadas pela camada bronze em todos os lotes?

O número total de linhas rejeitadas pela camada bronze em todos os lotes é 0 [SQL].

```sql
SELECT sum(bronze_rejected) AS total_linhas_rejeitadas FROM etl.batch
```

### D11 - Quantos commits foram enviados (pushed) às 15h de 15/01/2024?

Às 15h de 15/01/2024, foram enviados 679.685 commits (`diamond.platform_hourly_kpi`) [1, SQL].

```sql
SELECT commits_pushed FROM diamond.platform_hourly_kpi WHERE date_key = 20240115 AND hour_of_day = 15
```

### D12 - Quantos repositórios novos foram criados em todo o período carregado?

O total de repositórios novos criados em todo o período carregado é de 26.536 [SQL], conforme registrado na tabela `diamond.platform_hourly_kpi` [2].

```sql
SELECT sum(new_repositories) AS total_new_repositories FROM diamond.platform_hourly_kpi
```

### D13 - Todos os checks de qualidade com severidade error passaram no último resultado de cada lote? Quantos falharam?

Não, nem todos os checks de qualidade com severidade `error` passaram no último resultado de cada lote [2, SQL]. 

No total, **1.0** check com severidade `error` falhou [SQL].

```sql
WITH latest_runs AS (SELECT batch_id, max(checked_at) AS max_checked FROM etl.dq_result GROUP BY batch_id) SELECT sum(CASE WHEN passed THEN 0 ELSE 1 END) AS checks_failed FROM etl.dq_result r JOIN latest_runs l ON r.batch_id = l.batch_id AND r.checked_at = l.max_checked WHERE r.severity = 'error'
```

### P01 - Qual engine processa cada camada do medalhão neste projeto?

As engines que processam cada camada do medalhão no projeto são:

* **Landing**: `requests` [1, 2]
* **Bronze**: `Apache Beam` [1, 2, 3]
* **Silver**: `PySpark` [1, 2, 3, 5]
* **Gold**: `DuckDB` [1, 2, 3]
* **Diamond**: `DuckDB` [1, 2]

### P02 - Como a dim_repo evita criar versões falsas quando o lote só traz o nome do repositório?

Para evitar criar versões falsas e apagar atributos quando o lote traz apenas o nome do repositório (como em eventos do tipo `PushEvent`), a `dim_repo` utiliza um mecanismo de **herança de metadados** [1, 4]. 

Nesse processo, atributos como linguagem, licença e descrição — que só vêm preenchidos em eventos do tipo `PullRequestEvent` e `ForkEvent` — são herdados da última observação anterior que possuía esses metadados, utilizando a função `last_value(... IGNORE NULLS)` sobre um struct [1, 4]. Além disso, a coluna `has_metadata` é utilizada para indicar se o repositório foi observado com atributos completos ou se apenas o seu nome era conhecido [3, 4, 5].

### P03 - Se uma hora de novembro não rodou e as seguintes já rodaram, o que acontece quando ela é carregada depois?

Quando uma hora antiga (como uma hora de novembro) é carregada depois de as horas seguintes já terem rodado, acontecem os seguintes passos:

1. **Encaixe no histórico:** A hora entra no meio do histórico sem que as outras precisem ser reprocessadas [1, 3]. Graças ao SCD2 por observação (`sql/procedures/gold/sp_scd2_dim_actor.sql`), a linha do tempo das entidades afetadas é remontada a partir de todas as observações registradas [1, 2, 6].
2. **Preservação de chaves:** As chaves que já existiam são mantidas, garantindo a idempotência e a independência de ordem (o resultado final é idêntico ao de uma carga feita estritamente em ordem cronológica) [1, 2, 6].
3. **Re-apontamento de fatos:** Os fatos a partir da hora carregada que passaram a cair em outra versão são re-apontados [1, 6].
4. **Recálculo no Diamond:** As horas afetadas são marcadas na tabela `etl.dirty_hour` para que a camada diamond faça o recálculo necessário [1, 6].

### P04 - O que impede que um reprocessamento com menos linhas sobrescreva dados corretos?

O que impede que um reprocessamento com menos linhas sobrescreva dados corretos são mecanismos de proteção nas camadas bronze, silver e gold:

* **Bronze e Silver:** Os dados são gravados primeiro em `data/_staging/` e a promoção para o caminho final (`src/gharchive/guard.py`) compara a contagem da nova carga com a do manifesto publicado [1, 2]. Se a nova versão tiver menos linhas além da tolerância, a promoção é recusada com uma exceção `IncompleteBatchError`, o staging é descartado e a partição anterior é preservada intacta [1, 2, 3].
* **Gold:** O quality gate `silver/05_nao_encolhe_em_relacao_a_gold` verifica se a carga da silver possui menos eventos do que a gold já possui [2, 4]. Caso a nova carga seja menor, o lote é interrompido antes que qualquer procedure da gold seja executada, garantindo que os dados existentes sejam mantidos [2, 4, 5].

Caso a redução de linhas seja intencional (como na correção de duplicidades), é necessário utilizar o parâmetro `--allow-shrink` na bronze ou silver [2, 3].

### P05 - Por que existe o pool duckdb_writer no Airflow?

O pool `duckdb_writer` existe no Airflow porque o arquivo DuckDB aceita apenas um único processo escritor [1]. Portanto, todas as *tasks* que escrevem no warehouse utilizam esse pool configurado com 1 slot, criado pelo `airflow-init` [1].

### P06 - Como é calculado o engagement_score do scorecard diário de repositórios?

O `engagement_score` do scorecard diário de repositórios (`diamond.repo_daily_scorecard`) é calculado utilizando a seguinte fórmula da macro `diamond.fn_engagement_score` [2]:

$$\ln(1 + \text{commits}) + 2 \times \text{prs\_abertos} + 4 \times \text{prs\_mergeados} + 1{,}5 \times \text{issues\_abertas} + 3 \times \text{estrelas} + 3{,}5 \times \text{forks} + 2{,}5 \times \text{contribuidores\_humanos}$$

Essa regra aplica uma escala logarítmica aos commits — por serem fáceis de inflar com automação — enquanto PRs mergeados, estrelas e forks recebem pesos maiores por indicarem colaboração concluída e interesse real da comunidade [2].

### P07 - O que acontece com uma linha inválida do arquivo do GH Archive na bronze?

Quando uma linha do GH Archive é considerada inválida na camada bronze, ela é enviada para a dead-letter (`data/bronze/_rejected/`) acompanhada do motivo da rejeição, garantindo que nada seja descartado em silêncio [1, 2, 3, 5]. 

Uma linha é classificada como inválida quando não é um JSON, não é um objeto, não possui os campos obrigatórios (`id`, `type`, `created_at`, `actor` ou `repo`), ou apresenta um `id` que não é numérico [3]. O pipeline gerencia isso através do módulo `src/gharchive/bronze/parsing.py` [1] e da classe `ParseEvent` no Apache Beam (`src/gharchive/bronze/beam_pipeline.py`) [6], registrando a rejeição em formato JSONL [4].

### P08 - Onde fica guardada a chave da API do Gemini na infraestrutura de nuvem?

A chave da API do Gemini (`gemini-api-key`) fica guardada no **Secret Manager** na infraestrutura de nuvem da GCP [1]. 

O Terraform cria o recipiente do segredo por meio do módulo `secrets`, enquanto o seu valor real é gravado externamente (fora do state do Terraform) utilizando o comando do Google Cloud CLI (`gcloud secrets versions add`) [1, 2].

### P09 - Quais etapas a esteira de CI executa em um pull request?

A esteira de CI (`.github/workflows/ci.yml`) executa em todo pull request os seguintes jobs [1, 2]:

* `lint`: executa `ruff check` e `ruff format --check` [1].
* `tests`: roda o `pytest` para testes unitários e de procedures SQL contra o DuckDB (parsing da bronze, guard, assistente offline e procedures SCD2) [1, 2].
* `image-and-dags`: realiza o build da imagem Docker, verifica se o comando `airflow dags list-import-errors` retorna vazio e executa o pipeline de ponta a ponta utilizando uma amostra sintética [1, 2].
* `terraform`: executa `terraform fmt -check`, `init -backend=false` e `validate` [1].

### P10 - Como o e-mail dos autores de commits é tratado na silver?

Na camada silver, o e-mail do autor dos commits é pseudonimizado utilizando o algoritmo `sha256` (por motivos de conformidade com a LGPD) [1, 2, 3]. 

Na transformação executada em `src/gharchive/silver/spark_job.py`, o campo passa por uma limpeza antes de ser criptografado: o texto é convertido para letras minúsculas (`lower`) e os espaços extras são removidos (`trim`), sendo então armazenado na coluna `author_email_sha256` da tabela `silver.push_commits` [1, 4]:

```python
F.sha2(F.lower(F.trim("c.author.email")), 256).alias("author_email_sha256")
```
