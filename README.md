# Credit Risk Lakehouse

A medallion lakehouse on Databricks Free Edition for the [Home Credit Default Risk](https://www.kaggle.com/competitions/home-credit-default-risk) data and ECB macro series. The output is `gold.client_month` - one row per client and month with max DPD, a 90+ DPD default flag, exposure and macro columns - plus an SCD2 history and reproducible model-validation snapshots.

## What is inside

| Path | What it does |
|------|--------------|
| `databricks.yml` | Bundle root - targets `dev` (`credit_risk_dev`) and `prod` (`credit_risk_prod`). |
| `resources/credit_risk_pipeline.yml` | Lakeflow pipeline - Bronze, Silver, Gold and History tables. |
| `resources/*_job.yml` | Jobs - DQ report and validation snapshot. |
| `src/credit_risk/common/` | Config (catalog paths, anchor date, ECB series), schema hints, expectation rules. |
| `src/credit_risk/transformations/` | DataFrame in, DataFrame out - all cleaning, DPD and Gold logic. |
| `src/credit_risk/pipelines/` | Lakeflow table definitions that call the transformations. |
| `src/credit_risk/jobs/` | Entry points of the wheel jobs. |
| `src/credit_risk/ingestion/` | Uploads Kaggle and ECB files to the landing volume, demo correction file. |
| `infra/terraform/` | Schemas, landing volume and grants for each catalog. |
| `.github/workflows/` | `pr.yml` - lint, unit tests, bundle validate; `deploy.yml` - deploy to prod on merge to `main`. |
| `tests/unit/` | Transformations on local Spark with small hand-made CSV fixtures. |
| `tests/integration/` | SQL checks against a deployed catalog - row counts, unique keys, default rate. |
| `docs/` | Data model and default definition. |

### Tables

| Schema | Tables |
|--------|--------|
| `bronze` | One streaming table per source file, plus `_ingested_at`, `_source_file`, `_rescued_data`. |
| `silver` | Typed and cleaned tables, `<entity>_quarantine` for dropped rows, `installments` with partial payments aggregated. |
| `gold` | `contract_month`, `client_month`, `macro_month`. |
| `history` | `application_scd2`, `previous_application_scd2`, `validation_dataset`, `validation_snapshot`. |
| `monitoring` | `expectation_result` - expectation counters per pipeline update. |

Default = 90+ days past due on any Home Credit contract in the month (DPD part of CRR Art. 178 only). Details in `docs/default_definition.md`.

## Requirements

- Python 3.12, `uv`, Java 17 for local Spark (`tests/conftest.py` finds Homebrew `openjdk@17` if `JAVA_HOME` is not set).
- Databricks CLI with a `DEFAULT` profile in `~/.databrickscfg`. The same profile is used by Terraform and the upload scripts.
- Terraform >= 1.9.
- Kaggle files downloaded to a local folder (for example `data/`).
- GitHub repo secrets for CI: `DATABRICKS_HOST`, `DATABRICKS_TOKEN`.

## How to run

Local checks:

```bash
uv sync                                          # install dependencies
uv run ruff check . && uv run ruff format --check .   # lint
uv run pytest tests/unit -q                      # unit tests on local Spark
```

Full run on `dev`:

```bash
# once, in the SQL editor: CREATE CATALOG credit_risk_dev;
cd infra/terraform && terraform init && terraform apply -var-file=envs/dev.tfvars && cd ../..   # schemas and volume
uv run python -m credit_risk.ingestion.kaggle_landing --source-dir data --catalog credit_risk_dev   # upload Kaggle files
uv run python -m credit_risk.ingestion.ecb --catalog credit_risk_dev                               # fetch ECB series
uv run python -m credit_risk.ingestion.demo_correction --source-dir data --catalog credit_risk_dev # second version for SCD2
databricks bundle deploy -t dev                                    # deploy pipeline and jobs
databricks bundle run credit_risk_pipeline -t dev                  # run the pipeline
databricks bundle run dq_report_job -t dev                         # expectation results
databricks bundle run validation_snapshot_job -t dev --params as_of_month=2018-04-01   # validation snapshot
uv run pytest tests/integration -q                                 # check the dev catalog
```

Notes:

- On Free Edition the catalog can not be created through the REST API, only with `CREATE CATALOG` in SQL. Terraform imports it.
- Run `dq_report_job` after each pipeline update, the integration tests compare it with the event log.
- Prod: merge to `main` deploys the definitions, nothing is run. Data and runs on prod are manual, same commands with `-t prod` and `--catalog credit_risk_prod`. Terraform for prod uses `terraform workspace select prod` and `envs/prod.tfvars`, then switch back to `default`.
- The integration tests can check prod too:

```bash
CREDIT_RISK_CATALOG=credit_risk_prod uv run pytest tests/integration -q   # read-only checks on prod
```

## Results

Tables measured on `credit_risk_dev`, 2026-10-09 - 2026-10-11. Tests and a full recompute of Silver and Gold on prod: 2026-11-29, same row counts and default rate.

| Table / check | Value |
|---------------|------:|
| `gold.client_month` rows | 15,124,050 |
| `gold.client_month` clients | 344,074 |
| `gold.client_month` months | 96 |
| `gold.contract_month` rows | 13,932,955 |
| Client-months in default | 169,027 |
| Clients in default | 7,241 |
| Default rate in train (`TARGET`) | 8.07 % |
| Unit tests | 99 |
| Integration tests (dev and prod) | 76 |

DPD reconciliation (computed installment DPD vs source `SK_DPD`):

- `installment_dpd_default_matches_source` fails on 55,016 months (0.48 % of months with both values).
- 41,261 of them - installment paid in full, but 90+ days late; 13,587 - never paid in full.

Full numbers in `docs/default_definition.md`.

## Limitations

- The calendar is synthetic. The source has only day/month offsets, every date comes from one anchor `2018-05-01`.
- The macro join is illustrative. Home Credit's country is not disclosed, ECB series are euro area.
- Only the DPD part of the default definition, no materiality and no unlikeliness-to-pay.
- `default_flag` is not `TARGET`. It describes previous contracts, `TARGET` is the current application.
- No schedule - the pipeline and jobs are run by hand.
