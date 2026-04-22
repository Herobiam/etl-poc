# goAML CTR Nightly ETL — Proof of Concept

A minimal, easy-to-explain nightly ETL that ingests **goAML Cash Transaction
Report (CTR)** data from multiple sources, applies the reporting business rule
(**`amount_nad >= N$100,000`**), and loads it into a Postgres warehouse.

**Stack**: Airflow 2.9 · Spark 3.5 · Postgres 16 · MSSQL 2022 · FastAPI mock ·
Great Expectations · Docker Compose · GitHub Actions.

---

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    M[(MSSQL<br/>transactions)]
    C[[CSV<br/>customers + branches]]
    A(((Mock API<br/>FX rates)))
  end

  subgraph Airflow_DAG[goaml_poc_etl_dag]
    S1[source_ready_sensor]
    S2[validate_source_schema]
    S3[extract_to_staging<br/>SparkSubmit]
    S4[transform_business_rules<br/>SparkSubmit]
    S5[load_to_postgres]
    S6[data_quality_checks]
    S7[pipeline_success_notify]
    S1 --> S2 --> S3 --> S4 --> S5 --> S6 --> S7
  end

  M --> S3
  C --> S3
  A --> S4
  S4 -->|parquet| ST[(staging/curated<br/>parquet)]
  S5 --> PG[(Postgres DWH<br/>reporting.ctr_reportable)]
```

---

## Quick start

```bash
cp .env.example .env                 # edit if needed
make up                              # build + start the whole stack
make seed                            # (re)load sample MSSQL rows
open http://localhost:8080           # Airflow UI (admin / admin)
make trigger-dag                     # kick off one run
```

Check the result:

```bash
docker compose exec postgres-dwh \
  psql -U dwh -d goaml -c \
  "SELECT logical_date, COUNT(*), MIN(amount_nad), MAX(amount_nad)
     FROM reporting.ctr_reportable
    GROUP BY logical_date;"
```

---

## The 7-task flow

| # | Task                        | Operator              | What it does |
|---|-----------------------------|-----------------------|--------------|
| 1 | `source_ready_sensor`       | `DataSourceSensor` (custom) | Pings MSSQL, checks CSV files, probes mock-API `/health`. |
| 2 | `validate_source_schema`    | `PythonOperator`      | Compares live source columns to `config/schemas.yml` — fails fast on drift. |
| 3 | `extract_to_staging`        | `SparkSubmitOperator` | Pulls MSSQL + CSVs → partitioned parquet in `data/staging/`. |
| 4 | `transform_business_rules`  | `SparkSubmitOperator` | Joins reference data, normalises to NAD (N$) via FX API, keeps `amount_nad >= threshold`. |
| 5 | `load_to_postgres`          | `PythonOperator`      | Idempotent delete-by-`logical_date` + batch insert into `reporting.ctr_reportable`. |
| 6 | `data_quality_checks`       | `PythonOperator`      | Hard gate: zero rows below threshold and row count > 0. GE suite also available. |
| 7 | `pipeline_success_notify`   | `PythonOperator`      | Writes `data/audit/*.json` and optionally posts to Slack. |

---

## Folder structure

```
airflow-etl/
├── dags/                     Airflow DAGs
├── plugins/sensors/          Custom DataSourceSensor
├── etl/                      Pure-Python helpers (unit-tested, no Airflow/Spark imports)
│   ├── validators/
│   ├── transformations/
│   ├── loaders/
│   └── notifiers/
├── spark_jobs/               Spark drivers (thin; business logic lives in etl/)
├── config/                   business_rules.yml, schemas.yml, connection bootstrap
├── great_expectations/       Expectations + checkpoints
├── docker/                   Dockerfiles + seed SQL + mock API
├── data/                     Volume-mounted raw / staging / curated / audit (gitignored)
├── tests/{unit,dag,integration}
├── .github/workflows/ci.yml
├── docker-compose.yml
├── Makefile
└── pyproject.toml
```

---

## DataOps & GitOps

- **Config as code**: thresholds, schemas, and connections are YAML/JSON, env-overridable.
- **Idempotent loads**: every re-run for the same `logical_date` produces the same result.
- **Schema contracts**: drift → fail fast, not silent bad data.
- **Testing pyramid**:
  - unit (`tests/unit/`) — pure logic, runs in seconds
  - DAG integrity (`tests/dag/`) — import + topology checks
  - integration (`tests/integration/`) — opt-in, hits running compose stack
- **CI** (`.github/workflows/ci.yml`): lint + unit tests + DAG validate on every PR.
- **Pre-commit**: ruff, black, detect-secrets, yaml checks.
- **Branch protection** (manual): require CI green on `main`.

## Business rule (current)

Reportable ⇔ `transaction_type IN (CASH_DEPOSIT, CASH_WITHDRAWAL)` **AND**
`amount_nad >= CTR_THRESHOLD` (default N$100,000, configurable via env).

## Ports

| Service       | URL                          |
|---------------|------------------------------|
| Airflow       | http://localhost:8080        |
| Spark master  | http://localhost:8081        |
| Mock API      | http://localhost:8000/health |
| Postgres DWH  | `localhost:5433`             |
| MSSQL         | `localhost:1433`             |

## Troubleshooting

- `airflow-init` failed → usually MSSQL still starting; `make down && make up` once MSSQL logs show *"SQL Server is now ready for client connections"*.
- Spark job cannot reach MSSQL → connection env vars are passed via the operator's `env_vars`; check the Spark worker log for the full JDBC URL.
- DAG stuck in sensor → hit `http://localhost:8000/health` manually and run `docker compose ps`.
