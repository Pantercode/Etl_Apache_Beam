# Modelo de dados

A descrição de cada tabela e coluna mora em um lugar só, `src/gharchive/catalog.py`. O runner grava esse catálogo no DuckDB como `COMMENT ON`, então `SELECT * FROM duckdb_columns()` mostra a documentação junto com o tipo. Os prints de cada tabela estão em [tabelas.md](tabelas.md).

## Bronze

`bronze.gharchive_events`: uma linha por evento válido, com os blocos `actor`, `repo`, `org` e `payload` guardados como texto JSON exatamente como vieram. Colunas técnicas com prefixo `_`: lote, arquivo de origem, momento da ingestão e `_record_hash` (sha256 da linha original).

Uma linha é rejeitada quando não é JSON, não é objeto, não tem `id`, `type`, `created_at`, `actor` ou `repo`, ou tem `id` não numérico. A linha rejeitada vai para `data/bronze/_rejected/` com o motivo. Nada é descartado sem registro.

## Silver

| tabela | grão | observação |
| --- | --- | --- |
| `silver.events` | 1 evento | deduplicado por `event_id`; ator, repo e org achatados |
| `silver.push_commits` | 1 commit de um push | e-mail do autor pseudonimizado em sha256 |
| `silver.pull_requests` | 1 PullRequestEvent | tamanho, datas e estado do PR |
| `silver.issues` | 1 IssuesEvent | rótulos como lista |
| `silver.repo_metadata` | 1 observação de repo | atributos completos vindos de PR (base/head) e ForkEvent |

O schema dos payloads é declarado em `src/gharchive/silver/schemas.py`. Inferência de schema não é usada: um campo novo no GitHub não deve mudar tipo de coluna em produção.

A lista de commits que o GH Archive grava em cada PushEvent é truncada em 20. Por isso `fact_push.commit_count` usa `payload.size`, que é o total real, e não a contagem de linhas de `push_commits`.

## Gold

Esquema estrela com chaves substitutas e membro desconhecido `-1` em todas as dimensões.

```text
                 dim_date
                    |
 dim_actor ---- fact_event ---- dim_repo
  (SCD2)            |            (SCD2)
              dim_event_type

 fact_push e fact_pull_request herdam actor_sk/repo_sk de fact_event
```

### SCD tipo 2

`dim_actor` versiona `login`, `display_login` e `avatar_url`. `dim_repo` versiona nome (renomeações), dono, linguagem, descrição, branch padrão, fork e licença. Estrelas e forks não versionam porque mudam o tempo todo; entram como medida no diamond.

A dimensão não é atualizada só por comparação com a versão corrente. Cada lote grava uma **observação** por entidade (`gold.actor_observation`, `gold.repo_observation`): o último estado visto na hora, com o instante do primeiro evento da entidade naquela hora. A linha do tempo de cada entidade tocada pelo lote é remontada a partir de todas as observações dela:

1. ordena as observações por `first_seen_at`;
2. observações consecutivas com o mesmo `row_hash` viram uma única versão;
3. `valid_from` é o início do trecho; `valid_to` é o início da versão seguinte (exclusivo) ou `9999-12-31`;
4. versões cujo `(id, valid_from)` já existia mantêm a mesma chave substituta;
5. fatos de outros lotes, a partir da hora do lote, que passaram a cair em outra versão são re-apontados, e essas horas entram em `etl.dirty_hour` para o diamond recalcular.

Esse desenho dá duas propriedades que uma comparação simples com a versão corrente não dá:

- **idempotência**: rodar o mesmo lote de novo substitui a observação dele e produz a mesma dimensão;
- **independência de ordem**: uma hora carregada depois de horas mais novas é encaixada no meio do histórico. O resultado é o mesmo de uma carga em ordem, sem reprocessar as outras horas. `scripts/verificar_carga_fora_de_ordem.py` prova isso comparando dois warehouses.

**Herança de metadado no `dim_repo`.** Todo evento traz id e nome do repositório, mas só PullRequestEvent e ForkEvent trazem linguagem, licença e descrição. Numa observação sem metadado esses atributos são herdados da última observação anterior que tinha metadado (`last_value(... IGNORE NULLS)` sobre um struct). Sem isso, cada PushEvent "apagaria" a linguagem e criaria versões falsas. A coluna `has_metadata` indica se o repo já foi observado com atributos completos.

**Lookup nos fatos.** O evento aponta para a versão válida no instante em que aconteceu (`created_at >= valid_from AND created_at < valid_to`). Os fatos guardam também `actor_id` e `repo_id`, que são o que permite re-apontar a chave quando a linha do tempo muda.

A granularidade de mudança é a hora: se um login mudou no meio da hora, todos os eventos daquela hora apontam para a versão nova.

### Fatos

| fato | grão | medidas principais |
| --- | --- | --- |
| `fact_event` | 1 evento | tipo, ação do payload, ref_type |
| `fact_push` | 1 PushEvent | `commit_count`, `distinct_commit_count`, `distinct_authors`, `is_default_branch` |
| `fact_pull_request` | 1 ação em PR | `additions`, `deletions`, `changed_files`, `is_merged`, `hours_to_close` |

## Diamond

Produtos de dados com regra de negócio aplicada, sempre calculados a partir da gold.

| tabela | grão | regra |
| --- | --- | --- |
| `platform_hourly_kpi` | hora | volume, atores, repos, participação de bots, taxa de merge |
| `repo_daily_scorecard` | repo x dia | `engagement_score` e `rank_in_day` |
| `language_hourly_trend` | linguagem x hora | atividade de PR pela linguagem vigente (SCD2) no momento do evento |
| `contributor_profile` | contribuidor | segmento `automacao`, `core`, `regular` ou `casual` |

**Engagement score** (macro `diamond.fn_engagement_score`):

```text
ln(1 + commits) + 2 * prs_abertos + 4 * prs_mergeados + 1,5 * issues_abertas
+ 3 * estrelas + 3,5 * forks + 2,5 * contribuidores_humanos
```

Commits entram em escala logarítmica porque são fáceis de inflar com automação; merge, estrela e fork pesam mais porque indicam colaboração concluída e interesse da comunidade. O ranking desempata por `repo_id` para ser determinístico.

**Segmentação de contribuidores**, em ordem de precedência: `automacao` para contas de bot (sufixo `[bot]` e lista de bots conhecidos em `gold.fn_actor_kind`); `core` para quem tem 1 PR mergeado ou 20 commits; `regular` para 5 eventos ou mais; `casual` para o restante.

## Controle (`etl`)

| tabela | uso |
| --- | --- |
| `etl.batch` | um registro por hora com URL, SHA-256, bytes, contagens por camada e status |
| `etl.procedure_run` | cada execução de procedure com métricas, duração e erro |
| `etl.dq_result` | cada check de qualidade com severidade, linhas com problema e amostra |
| `etl.dirty_hour` | horas que o diamond precisa recalcular por causa de um lote |
| `etl.schema_migration` | scripts de DDL aplicados e o checksum de cada um |
