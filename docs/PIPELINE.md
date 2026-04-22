# goAML CTR Nightly ETL — End-to-End Guide

A comprehensive walkthrough of the `goaml_poc_etl_dag` pipeline: what each component does, how Airflow and Spark cooperate, and how to drive both UIs.

---

## 1. The Big Picture

This project extracts financial transactions from three heterogeneous sources, enriches them with FX rates, filters to reportable Cash Transaction Reports (CTRs ≥ 100,000 NAD), and loads them into a Postgres data warehouse — every night at 02:00.

```
                ┌─────────────────────────────────────────────────────────────┐
                │                       AIRFLOW (Orchestrator)                │
                │   Decides WHAT runs, WHEN, and in what ORDER                │
                └───────────────────────────────┬─────────────────────────────┘
                                                │ submits Spark jobs
                                                ▼
                ┌─────────────────────────────────────────────────────────────┐
                │                         SPARK (Executor)                    │
                │   Actually READS, TRANSFORMS and WRITES large data          │
                └─────────────────────────────────────────────────────────────┘

  Sources                    Pipeline stages                   Sinks
  ─────────                  ───────────────                   ───────
  MSSQL ──┐                                                    ┌── Postgres DWH
  CSV   ──┼──▶ Extract ──▶ Transform ──▶ Load ──▶ DQ ──▶ Email ┤
  API   ──┘                                                    └── Audit JSON
```

---

## 2. Service Map (docker-compose)

| Service | Port (host) | Role |
|---|---|---|
| `airflow-webserver` | 8080 | Airflow UI (http://localhost:8080, admin/admin) |
| `airflow-scheduler` | — | Parses DAGs, schedules & dispatches tasks |
| `postgres-airflow` | — | Airflow metadata DB (DAG runs, XComs, logs) |
| `postgres-dwh` | 5433 | **Target** data warehouse (`reporting.ctr_reportable`) |
| `mssql` | 1433 | **Source** — simulated core banking (transactions) |
| `mssql-seed` | — | One-shot container that loads 1000 seed rows via `sqlcmd` |
| `mock-api` | 8000 | **Source** — FX rates + `/health` endpoint |
| `spark-master` | 8081 | Spark cluster master + UI |
| `spark-worker` | — | Runs Spark executors |

All services sit on the same docker network, so DNS names like `mssql`, `postgres-dwh`, `spark://spark-master:7077` just work.

---

## 3. The DAG — Step by Step

DAG file: [dags/goaml_poc_etl_dag.py](../dags/goaml_poc_etl_dag.py)

Eight tasks, strictly linear:

```
pipeline_start_notify
        ▼
source_ready_sensor
        ▼
validate_source_schema
        ▼
extract_to_staging            ◀── Spark job
        ▼
transform_business_rules      ◀── Spark job
        ▼
load_to_postgres
        ▼
data_quality_checks
        ▼
pipeline_success_notify
```

### 3.1 `pipeline_start_notify` (PythonOperator)
Sends a **start email** via Gmail SMTP: subject `[START] goaml_poc_etl_dag <ds> - extraction starting`. Reads the CTR threshold from [config/thresholds.yml](../config/thresholds.yml) and stamps it into the body.

### 3.2 `source_ready_sensor` (custom DataSourceSensor)
Custom sensor in [plugins/sensors/data_source_sensor.py](../plugins/sensors/data_source_sensor.py). Pokes every 30s (timeout 10 min) until ALL of these succeed:
- MSSQL connection healthy (`mssql_src` Airflow conn)
- Postgres DWH healthy (`postgres_dwh`)
- CSVs present in `/opt/airflow/data/raw/`
- `GET http://mock-api:8000/health` returns 2xx

If any stays down, the DAG fails fast rather than wasting Spark resources.

### 3.3 `validate_source_schema` (PythonOperator)
Reads [config/schemas.yml](../config/schemas.yml) and compares declared columns/types against the **live** MSSQL `INFORMATION_SCHEMA`. If someone drops a column upstream, we fail here — before Spark is even invoked. Logic: [etl/validators/schema_validator.py](../etl/validators/schema_validator.py).

### 3.4 `extract_to_staging` (SparkSubmitOperator) ⚡
Airflow submits [spark_jobs/extract_to_staging.py](../spark_jobs/extract_to_staging.py) to the Spark cluster via the `spark_default` connection (`spark://spark-master:7077`).

Spark does the heavy lifting:
- Reads `dbo.transactions` for the logical date from MSSQL via JDBC (`mssql-jdbc`).
- Reads `customers.csv`, `branches.csv` from shared volume `/opt/data/raw`.
- Writes partitioned Parquet under `/opt/data/staging/<source>/dt=<ds>/`.

### 3.5 `transform_business_rules` (SparkSubmitOperator) ⚡
Submits [spark_jobs/transform_ctr.py](../spark_jobs/transform_ctr.py):
- Reads the staging Parquet written by step 3.4.
- Calls `http://mock-api:8000/fx-rates` for the day's FX table.
- Joins transactions + customers + branches + FX.
- Computes `amount_nad = amount * fx_rate`.
- Filters `amount_nad >= threshold_nad` (100,000 NAD).
- Writes curated Parquet to `/opt/data/curated/ctr_reportable/dt=<ds>/`.

**Why Spark here?** Joins across heterogeneous sources + columnar Parquet output + horizontal scalability when the transaction volume grows.

### 3.6 `load_to_postgres` (PythonOperator)
Thin Python loader ([etl/loaders/postgres_loader.py](../etl/loaders/postgres_loader.py)) using `psycopg2`:
1. `DELETE FROM reporting.ctr_reportable WHERE logical_date = %s` (idempotent re-runs).
2. `COPY`-style insert of the curated Parquet rows.
3. Push `rows_loaded` to XCom for downstream reporting.

### 3.7 `data_quality_checks` (PythonOperator)
Two hard gates in SQL:
- `COUNT(*) WHERE amount_nad < threshold` must be **0** (nothing sneaks below).
- `COUNT(*) WHERE logical_date = %s` must be **> 0** (we actually loaded something).

Great Expectations suite lives in [great_expectations/](../great_expectations/) for richer post-hoc analysis; this task is the blocker. Pushes `total_rows` to XCom.

### 3.8 `pipeline_success_notify` (PythonOperator)
- Writes audit JSON to `/opt/data/audit/<dag_id>_<run_id>.json`.
- Posts to Slack (if `SLACK_WEBHOOK_URL` set — optional).
- Sends the **final email**: subject `[SUCCESS] goaml_poc_etl_dag <ds> - N CTR transactions >= 100000 NAD`, audit JSON attached.

---

## 4. How Airflow and Spark Are Linked

| Concern | Airflow's job | Spark's job |
|---|---|---|
| Scheduling | ✅ cron `0 2 * * *` | ❌ |
| Task ordering / retries | ✅ DAG edges, `retries=2` | ❌ |
| Credentials / connections | ✅ `spark_default`, `mssql_src`, `postgres_dwh` | uses what Airflow passes |
| Data movement | ❌ (just orchestrates) | ✅ reads/writes |
| Transformation logic | ❌ | ✅ joins, filters, FX math |
| Observability | ✅ task logs, XCom, UI | ✅ stages, executors, Spark UI |

### 4.1 The four integration points

Airflow and Spark are two entirely separate processes that never share memory. They integrate at exactly four boundaries:

1. **A registered Airflow Connection** (`spark_default`) — tells Airflow *where* the Spark cluster lives.
2. **The `SparkSubmitOperator`** — tells Airflow *what code* to run and *with which args*.
3. **Shared filesystem volumes** — the data channel (in) and (out).
4. **Process exit code** — the only thing Airflow looks at to decide success/failure.

We'll walk through each with the actual code.

### 4.2 The `spark_default` connection — where Spark lives

Set once by the `airflow-init` container via [config/bootstrap_connections.py](../config/bootstrap_connections.py):

```python
_upsert(
    Connection(
        conn_id="spark_default",
        conn_type="spark",
        host="spark://spark-master",
        port=7077,
        extra='{"deploy-mode": "client"}',
    )
)
```

Key points:
- `host="spark://spark-master"` — resolved by Docker's internal DNS to the `spark-master` container.
- Port **7077** is the Spark standalone-mode RPC port (not the UI, which is 8081).
- `deploy-mode: client` means the Spark **driver** runs inside the Airflow container that issues `spark-submit`, not inside the cluster. The **executors** run on `spark-worker`.

### 4.3 The `SparkSubmitOperator` — what gets submitted

From [dags/goaml_poc_etl_dag.py](../dags/goaml_poc_etl_dag.py):

```python
extract = SparkSubmitOperator(
    task_id="extract_to_staging",
    application=f"{SPARK_JOBS}/extract_to_staging.py",   # path INSIDE the Airflow container
    conn_id="spark_default",
    name="goaml_extract_to_staging",                     # shows up in Spark Master UI
    packages="com.microsoft.sqlserver:mssql-jdbc:12.6.3.jre11,"
             "org.postgresql:postgresql:42.7.3",
    application_args=[
        "--logical-date", "{{ ds }}",                    # Jinja → templated at runtime
        "--staging-root", "/opt/data/staging",
    ],
    env_vars={
        "MSSQL_HOST": os.environ.get("MSSQL_HOST", "mssql"),
        "MSSQL_PORT": os.environ.get("MSSQL_PORT", "1433"),
        "MSSQL_USER": os.environ.get("MSSQL_USER", "sa"),
        "MSSQL_PASSWORD": os.environ.get("MSSQL_PASSWORD", ""),
        "MSSQL_DB": os.environ.get("MSSQL_DB", "goaml_src"),
    },
    verbose=False,
)
```

Under the hood, `SparkSubmitOperator` (from `apache-airflow-providers-apache-spark`) does this when the task runs:

1. **Resolve the connection**: looks up `spark_default` → builds `--master spark://spark-master:7077 --deploy-mode client`.
2. **Build the CLI**: assembles a `spark-submit` command roughly equivalent to:
   ```bash
   spark-submit \
     --master spark://spark-master:7077 \
     --deploy-mode client \
     --name goaml_extract_to_staging \
     --packages com.microsoft.sqlserver:mssql-jdbc:12.6.3.jre11,org.postgresql:postgresql:42.7.3 \
     --conf spark.yarn.appMasterEnv.MSSQL_HOST=mssql \
     /opt/airflow/spark_jobs/extract_to_staging.py \
     --logical-date 2026-04-22 \
     --staging-root /opt/data/staging
   ```
3. **Launch as subprocess**: `Popen(cmd, stdout=PIPE, stderr=PIPE)` from inside the `airflow-scheduler` container.
4. **Stream logs** line-by-line into the Airflow task log (what you see in the UI's Logs tab).
5. **Wait** for the subprocess to exit and check the return code.

The `SparkSubmitHook` (wrapped by the operator) lives in the provider package; its source is at `airflow/providers/apache/spark/hooks/spark_submit.py` if you want to read it.

### 4.4 What happens inside the Spark job

Once `spark-submit` starts, [spark_jobs/extract_to_staging.py](../spark_jobs/extract_to_staging.py) runs this:

```python
from spark_jobs.common.spark_session import build_spark

def main(logical_date: str, staging_root: str) -> None:
    spark = build_spark("goaml_extract_to_staging")     # driver attaches to cluster here
    mssql_url = (
        f"jdbc:sqlserver://{os.environ['MSSQL_HOST']}:{os.environ['MSSQL_PORT']};"
        f"databaseName={os.environ['MSSQL_DB']};encrypt=false;trustServerCertificate=true"
    )
    transactions = read_mssql(spark, url=mssql_url, table="dbo.transactions", ...)
    transactions = transactions.where(f"transaction_date = DATE('{logical_date}')")
    write_parquet(transactions, f"{staging_root}/transactions/dt={logical_date}")
```

And [spark_jobs/common/spark_session.py](../spark_jobs/common/spark_session.py):

```python
def build_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
```

Note: `.master()` is **not** set in code. It's picked up from the `--master` flag that `SparkSubmitOperator` added. That's the integration seam — Airflow picks the master, the job honours it.

When `getOrCreate()` runs:
- The driver (inside airflow-scheduler) opens a TCP connection to `spark-master:7077`.
- Master allocates executor slots on `spark-worker` (started from the same image).
- Workers pull the Python script bytes from the driver and start PySpark executors.
- JDBC jars are found on the classpath because they're baked into the Spark image at `/opt/bitnami/spark/jars/` — see [docker/spark/Dockerfile](../docker/spark/Dockerfile):
  ```dockerfile
  RUN python -c "urllib.request.urlretrieve('.../mssql-jdbc-12.6.3.jre11.jar', '/opt/bitnami/spark/jars/mssql-jdbc.jar')"
  ```
- The `packages=` arg on the operator is a belt-and-braces fallback so the driver's classpath also has the drivers; Ivy caches them once.

### 4.5 The data channel — shared volumes

Airflow and Spark never hand data to each other in-memory or over RPC. All data passes through a shared bind-mounted host directory. From [docker-compose.yml](../docker-compose.yml):

```yaml
x-airflow-common: &airflow-common
  volumes:
    - ./dags:/opt/airflow/dags
    - ./spark_jobs:/opt/airflow/spark_jobs      # Airflow needs to SEE the .py to submit it
    - ./data:/opt/airflow/data                  # for PythonOperator tasks
    - ./data:/opt/data                          # SAME path Spark uses
    - ./plugins:/opt/airflow/plugins
    - ./etl:/opt/airflow/etl
    - ./config:/opt/airflow/config

spark-master:
  build: { context: ., dockerfile: docker/spark/Dockerfile }
  volumes:
    - ./spark_jobs:/opt/spark_jobs
    - ./data:/opt/data                          # same host ./data → same files

spark-worker:
  volumes:
    - ./spark_jobs:/opt/spark_jobs
    - ./data:/opt/data
```

The crucial trick: **both sides see the host's `./data` directory**, but mounted at `/opt/data` (Spark) and also at `/opt/data` inside Airflow. That's why the Spark task uses `--staging-root /opt/data/staging` and the downstream Python load task reads the same parquet from a path that resolves to the identical bytes on disk.

### 4.6 The return channel — exit code + XCom

Spark tasks communicate status to Airflow in two ways:

1. **Process exit code** — `sys.exit(0)` on success, non-zero on exception. `SparkSubmitOperator` reads this and sets the task state. No return value makes it back into Airflow (Spark tasks can't push XCom — they're a separate process).
2. **Files on disk** — Spark writes Parquet; the next Python task reads it.

By contrast, PythonOperator tasks like `load_to_postgres` push values directly:

```python
context["ti"].xcom_push(key="rows_loaded", value=result.inserted)
```

And the notifier reads them back:

```python
rows_loaded = ti.xcom_pull(task_ids="load_to_postgres", key="rows_loaded") or 0
```

### 4.7 End-to-end sequence diagram

```
  ┌────────────┐                      ┌──────────────┐   ┌──────────────┐
  │ scheduler  │                      │ spark-master │   │ spark-worker │
  └─────┬──────┘                      └──────┬───────┘   └──────┬───────┘
        │                                     │                  │
        │ 1. task starts (SparkSubmitOperator)│                  │
        │                                     │                  │
        │ 2. spark-submit ─────────────────▶ subprocess in scheduler container
        │                                     │                  │
        │ 3. driver TCP connect :7077  ──────▶│                  │
        │                                     │ 4. allocate      │
        │                                     │    executor  ───▶│ start JVM
        │                                     │                  │
        │◀── 5. driver stdout/stderr streamed back via Popen.stdout
        │                                     │                  │
        │    (driver reads MSSQL via JDBC, splits partitions,                │
        │     sends serialized tasks to executor, collects results)          │
        │                                     │                  │
        │                                     │                  │ writes
        │                                     │                  │ /opt/data/staging/...
        │                                     │                  │
        │ 6. driver exits ◀───────────────────┤◀─────────────────┤
        │ 7. subprocess returncode = 0        │                  │
        │ 8. Airflow marks task success       │                  │
        │                                     │                  │
        │ 9. next Python task reads the parquet files from shared volume     │
```

### 4.8 How to trace a real run

When the Spark task runs, you can follow the call chain live:

| Layer | Where to look |
|---|---|
| Airflow task state | UI → Grid → click cell |
| `spark-submit` CLI that was built | Task log, very first lines |
| Driver stdout (your `print(...)` from the job) | Task log, middle section |
| Application registered on the cluster | http://localhost:8081 → Running Applications |
| Per-stage task metrics | Click app name → "Application Detail UI" → http://localhost:4040 while running |
| Executor logs | http://localhost:8081 → worker → stdout/stderr |
| Output files | `ls data/staging/transactions/dt=<ds>/` on the host |

---

## 5. Using the Airflow UI — http://localhost:8080

Login: **admin / admin**

### 5.1 DAGs page (home)
- Toggle the DAG on (leftmost switch). Off means the scheduler ignores it.
- ▶️ button triggers an ad-hoc run (top-right of each DAG).
- Green/red dots = historical run states.

### 5.2 Grid view (click the DAG name)
- Columns = runs; rows = tasks. Cells coloured by state (green=success, red=failed, yellow=up_for_retry).
- Click a cell → task instance panel with **Logs**, **XCom**, **Details**, **Rendered Template** tabs.
- **Logs tab**: full stdout of the task, including `spark-submit` output for the Spark tasks.
- **XCom tab**: see `rows_loaded`, `total_rows`, return values.

### 5.3 Graph view
Visualises dependencies. Useful to confirm the linear chain is intact.

### 5.4 Admin → Connections
Verify these exist (created by `airflow-init`):
- `spark_default` → `spark://spark-master:7077`
- `mssql_src` → mssql:1433 / goaml_src
- `postgres_dwh` → postgres-dwh:5432 / goaml_dwh

### 5.5 Clearing / re-running
- Select tasks in Grid view → **Clear** button = re-run just those tasks.
- **Mark Success** = pretend it succeeded (use sparingly for stuck runs).

### 5.6 Useful CLI equivalents

```bash
# List DAGs
docker compose exec airflow-scheduler airflow dags list

# Trigger a run
docker compose exec airflow-scheduler airflow dags trigger goaml_poc_etl_dag

# See task states of the latest run
docker compose exec airflow-scheduler airflow dags list-runs -d goaml_poc_etl_dag

# Tail a task log
docker compose exec airflow-scheduler bash -c \
  "tail -f /opt/airflow/logs/dag_id=goaml_poc_etl_dag/run_id=<run_id>/task_id=extract_to_staging/attempt=1.log"

# Reparse after code change (usually automatic every 30s)
docker compose exec airflow-scheduler airflow dags reserialize
```

---

## 6. Using the Spark UI — http://localhost:8081

Two UIs to know:

### 6.1 Master UI (http://localhost:8081)
Always available. Shows:
- **Workers** panel: how many workers are alive, cores available, memory.
- **Running Applications**: live list of Spark jobs (one per Airflow Spark task while it runs).
- **Completed Applications**: click an app → executor list, driver stdout/stderr, environment.

### 6.2 Driver / Application UI (http://localhost:4040 — ONLY while a job runs)
When a Spark job is in flight, its driver exposes a rich UI on 4040. Key tabs:
- **Jobs**: each `action` (e.g. write, count) → timeline of stages.
- **Stages**: task-level metrics (shuffle read/write, duration, GC).
- **SQL / DataFrame**: query plans, physical plan with pushdown info (see which filters pushed to JDBC).
- **Executors**: memory, task counts, log links per executor.
- **Environment**: all conf values — great for verifying `spark.jars.packages` picked up your JDBC driver.

Because the jobs are short, the UI disappears quickly. To keep the master's **Completed Applications** link working, ensure `spark.eventLog.enabled=true` (already set on the image).

### 6.3 Reading the logs

From the host:
```bash
# Driver stdout (from the Airflow scheduler container — that's where client-mode driver runs)
docker compose logs airflow-scheduler | grep -A2 "goaml_extract"

# Worker / executor logs
docker compose logs spark-worker | tail -50
```

---

## 7. Configuration You'll Actually Touch

| File | Purpose |
|---|---|
| [.env](../.env) | Secrets — DB passwords, SMTP credentials |
| [config/thresholds.yml](../config/thresholds.yml) | CTR threshold (100,000 NAD) |
| [config/schemas.yml](../config/schemas.yml) | Expected source table/CSV columns |
| [docker-compose.yml](../docker-compose.yml) | Services, ports, volumes, env passthrough |
| [requirements/airflow.txt](../requirements/airflow.txt) | Python deps baked into the Airflow image |

---

## 8. Common Workflows

### Bring the stack up / down
```bash
make up      # start everything; one-shot seeder loads 1000 rows into MSSQL
make down    # stop containers
make test    # run pytest (21 tests)
```

### Run the pipeline on demand
1. Open http://localhost:8080
2. Find `goaml_poc_etl_dag` → click ▶️.
3. Watch Grid view turn green left-to-right.
4. When `extract_to_staging` or `transform_business_rules` is running, open http://localhost:8081 to watch the Spark app.
5. Check inbox for two emails (start + success).
6. Inspect the DWH:
```bash
docker compose exec postgres-dwh psql -U dwh -d goaml_dwh \
  -c "SELECT logical_date, COUNT(*) FROM reporting.ctr_reportable GROUP BY 1 ORDER BY 1 DESC;"
```

### Iterate on a Spark job
1. Edit [spark_jobs/transform_ctr.py](../spark_jobs/transform_ctr.py).
2. No rebuild needed — the `spark_jobs/` folder is bind-mounted into the Spark containers.
3. In Airflow UI → Grid → click the `transform_business_rules` cell of the latest run → **Clear** → it re-runs with the new code.

### Iterate on DAG Python code
1. Edit [dags/goaml_poc_etl_dag.py](../dags/goaml_poc_etl_dag.py).
2. Scheduler picks up changes within ~30s; refresh the UI.
3. If you changed imports, `docker compose restart airflow-scheduler airflow-webserver`.

---

## 9. Troubleshooting Quick Reference

| Symptom | Likely cause | Fix |
|---|---|---|
| `source_ready_sensor` times out | Mock API or MSSQL down | `docker compose ps` → restart unhealthy service |
| Spark task fails with `No suitable driver` | JDBC jar not picked up | Check `packages=` in SparkSubmitOperator matches |
| `load_to_postgres` inserts 0 rows | Transform filter too strict / wrong date | Check `/opt/data/curated/ctr_reportable/dt=<ds>/` has parquet files |
| DQ task fails with `below > 0` | Threshold mismatch between Spark and config | Align `CTR_THRESHOLD` env with `config/thresholds.yml` |
| No emails received | SMTP vars not set | Check `.env` has `SMTP_*` and `docker compose up -d airflow-scheduler` was run after |
| DAG not visible in UI | Parse error | `docker compose logs airflow-scheduler | grep ERROR` |

---

## 10. Where to Read the Code

- DAG: [dags/goaml_poc_etl_dag.py](../dags/goaml_poc_etl_dag.py)
- Custom sensor: [plugins/sensors/data_source_sensor.py](../plugins/sensors/data_source_sensor.py)
- Spark extract: [spark_jobs/extract_to_staging.py](../spark_jobs/extract_to_staging.py)
- Spark transform: [spark_jobs/transform_ctr.py](../spark_jobs/transform_ctr.py)
- Postgres loader: [etl/loaders/postgres_loader.py](../etl/loaders/postgres_loader.py)
- Schema validator: [etl/validators/schema_validator.py](../etl/validators/schema_validator.py)
- Notifiers (Slack + Email): [etl/notifiers/slack.py](../etl/notifiers/slack.py)
- Config loader: [etl/config.py](../etl/config.py)
- Tests: [tests/](../tests/)
