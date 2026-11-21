# Infraestrutura e CI/CD

## Ambiente local

`docker-compose.yml` sobe Postgres (metadados do Airflow), `airflow-init`, `airflow-apiserver` (UI em http://localhost:8080), `airflow-scheduler`, `airflow-dag-processor` e o assistente em http://localhost:8501. Todos usam a mesma imagem `docker/Dockerfile`.

O compose usa LocalExecutor. Para ambiente local, `SIMPLE_AUTH_MANAGER_ALL_ADMINS` libera a UI sem login. Em qualquer ambiente compartilhado, troque pelo FAB auth manager.

## Terraform (GCP)

```text
terraform/
  modules/
    storage/    um bucket por zona: landing, bronze, silver, warehouse
    secrets/    Secret Manager (gemini-api-key) + acesso da SA do pipeline
    registry/   Artifact Registry para a imagem da plataforma
    identity/   SA do pipeline, SA de deploy e Workload Identity Federation
  envs/
    dev/        composição dos módulos, backend GCS
```

Decisões:

- **Bucket por camada.** Permissão e retenção ficam simples: landing expira em 30 dias; bronze vai para NEARLINE em 30 dias e silver em 90; o bucket do warehouse tem versionamento e guarda as 10 últimas versões do arquivo DuckDB como ponto de restauração.
- **Segredo fora do state.** O Terraform cria o segredo `gemini-api-key` vazio e dá acesso à service account do pipeline. O valor é gravado fora do Terraform:

  ```bash
  echo -n "$GEMINI_API_KEY" | gcloud secrets versions add gemini-api-key --data-file=-
  ```

- **Sem chave de service account no GitHub.** O GitHub Actions troca o token OIDC do workflow por credencial GCP via Workload Identity Federation. A condição do provider aceita só o repositório configurado em `github_repository`.

```bash
cd terraform/envs/dev
cp terraform.tfvars.example terraform.tfvars    # preencher
terraform init -backend-config="bucket=<bucket-do-state>"
terraform plan
terraform apply
terraform output github_actions                 # valores para as variables do repositório
```

## CI (`.github/workflows/ci.yml`)

Roda em todo pull request e push na `main`:

| job | o que garante |
| --- | --- |
| `lint` | `ruff check` e `ruff format --check` |
| `tests` | pytest: parsing da bronze, guard, assistente offline e procedures SCD2 executadas no DuckDB |
| `image-and-dags` | build da imagem, `airflow dags list-import-errors` vazio e pipeline ponta a ponta numa amostra sintética |
| `terraform` | `terraform fmt -check`, `init -backend=false` e `validate` |

## CD (`.github/workflows/cd.yml`)

Dispara quando o CI termina verde na `main`, ou manualmente:

1. `terraform`: `plan` e `apply` no environment `dev`. O environment pode exigir aprovação manual em Settings > Environments.
2. `image`: build e push para o Artifact Registry com tag do commit e `latest`.
3. `rag-quality-gate`: roda o pipeline em três horas reais, indexa e avalia o assistente. Abaixo de 80% de acurácia o job falha e o relatório sobe como artefato.

Variables do repositório, tiradas do `terraform output github_actions`: `GCP_PROJECT_ID`, `GCP_WORKLOAD_IDENTITY_PROVIDER`, `GCP_DEPLOYER_SERVICE_ACCOUNT`, `GCP_IMAGE_REPOSITORY`, `TF_STATE_BUCKET` e `BUCKET_PREFIX`. Secret: `GEMINI_API_KEY`.
