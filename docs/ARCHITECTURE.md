# CommercePulse Architecture Guide

A plain-English walkthrough of how CommercePulse works end to end — written so you can read, explain, and maintain every piece yourself.

---

## 1. Main Project Folders

```text
Depi_Project/
├── src/depi_project/        # Core Python package (DB, cleaning, ETL, ML, Kafka)
│   ├── dbconnection/        # Shared PostgreSQL engine factory
│   ├── cleaning/            # DataFrame quality checks used by notebooks
│   ├── etl/                 # Bronze reader, Silver incremental loader, Gold ML loader
│   ├── ml/                  # Batch ML verification and prediction runner
│   └── streaming/           # Original Kafka pipeline + continuous Kafka Simulator
├── notebooks/               # Papermill Jupyter notebooks that clean Bronze → Parquet
├── cleaned_data/            # Cleaned Parquet staging files
├── sql/                     # Silver DDL and Gold Galaxy Schema ETL SQL
├── depi_dbt/depi_analytics_new/  # dbt project building 10 Gold analytical views
├── airflow/                 # Airflow DAG, Dockerfile, and Docker Compose stack
├── models/                  # Saved MLflow & joblib model artifacts + training notebooks
├── reports/ml_predictions/  # Batch ML prediction Parquet outputs & JSON summary
├── scripts/                 # One-time profit model exporter script
├── streamlit_app/           # 8-page Streamlit web platform (UI, services, components)
└── tests/                   # Unit and integration tests (pytest)
```

---

## 2. Bronze, Silver, and Gold Data Flow

CommercePulse uses a **Medallion Architecture** in PostgreSQL:

1. **Bronze (`bronze.*`)**: Raw copies of the 7 e-commerce tables (`users`, `products`, `distribution_centers`, `inventory_items`, `orders`, `order_items`, `events`). Nothing is modified here.
2. **Cleaning Notebooks (`notebooks/*.ipynb`)**: Read Bronze tables with `depi_project.etl.bronze.load_table()`, clean types and missing values, and write Parquet files into `cleaned_data/`.
3. **Silver (`silver.*`)**: `depi_project.etl.silver.load_script` reads each Parquet file, drops duplicate primary keys, checks `MAX(pk)` in Silver, and appends only newer rows inside a transaction.
4. **Gold (`gold.*`)**: `sql/gold/galaxy_schema_etl.sql` builds the **Galaxy Schema**:
   - **6 Dimensions**: `dim_date`, `dim_user`, `dim_product`, `dim_location`, `dim_distribution_center`, `dim_event_profile` (with `-1` "Unknown" rows so joins never lose records).
   - **4 Fact Tables**: `fact_sales`, `fact_inventory`, `fact_events`, and `fact_stream_events_hourly`.

---

## 3. Airflow Workflow

The DAG [`airflow/dags/depi_etl_dag.py`](../airflow/dags/depi_etl_dag.py) (`depi_notebooks_to_silver`, scheduled daily at `02:00 Africa/Cairo`) orchestrates the full batch pipeline:

```text
7 Cleaning Notebooks ──▶ check_parquet_files ──▶ load_silver ──▶ gold
                                                                  │
                    ┌─────────────────────────────────────────────┴────────────────────────┐
                    ▼                                                                      ▼
          dbt_run ─▶ dbt_test ─▶ ml_ensure_models ─▶ ml_predict             send_to_kafka ─▶ read_from_kafka
```

- `dbt_run` / `dbt_test` execute in `/opt/airflow/dbt_venv`.
- `ml_ensure_models` / `ml_predict` execute in `/opt/airflow/ml_venv` (verifying saved models exist without retraining unnecessarily, then writing fresh batch predictions).

---

## 4. Original Kafka Pipeline vs. Continuous Simulator

There are **two completely isolated Kafka paths** that share the same Kafka broker (`kafka:9092`) without interfering with each other:

| Aspect | Original Airflow Pipeline | Continuous Event Simulator |
|:--|:--|:--|
| **Purpose** | Scheduled hourly event aggregation | Interactive live-style event replay & monitoring |
| **Source** | `silver.events` | `silver.events` |
| **Kafka Topic** | `thelook.events` | `thelook.events.simulated` |
| **Consumer Group** | `depi-events-hourly` | `depi-events-simulator` |
| **Checkpoints** | `stream.state` (`producer`, `consumer`) | `stream.kafka_simulator_runs` + `stream.state` (`simulator_consumer`) |
| **Target Tables** | `gold.fact_stream_events_hourly` | `stream.kafka_simulator_messages` + `stream.kafka_simulator_hourly` |
| **Triggered By** | Airflow DAG (`producer.py`, `consumer.py`) | Always-on Docker services (`simulator_controller.py`, `simulator_consumer.py`) controlled from Streamlit |

### Original Kafka Producer & Consumer
- **`src/depi_project/streaming/producer.py`**: Reads a bounded slice (`BATCH_SIZE`) from `silver.events` after `(last_created_at, last_id)` in `stream.state`, sends to `thelook.events`, flushes, and advances the cursor.
- **`src/depi_project/streaming/consumer.py`**: Polls `thelook.events`, matches events to `gold.dim_date` and `gold.dim_event_profile`, aggregates hourly counts into `gold.fact_stream_events_hourly`, saves `last_offset` in `stream.state`, and commits Kafka offsets only after PostgreSQL commits.

### How Continuous Simulator Streaming Works
Because historical `silver.events` data is replayed on demand, the simulator tracks separate timestamps (`event_timestamp` for the original event time, `published_at` for Kafka send time, and `consumed_at` / `processed_at` for consumer receipt/commit time):

```text
Streamlit UI (08_Real_Time_Activity.py)
   │  writes Start / Pause / Resume / Stop commands
   ▼
PostgreSQL (stream.kafka_simulator_runs)
   ▲  polled by independent controller
   │
SimulatorController (simulator_controller.py)
   │  reads silver.events continuously in (created_at, id) order
   │  saves checkpoint after each Kafka flush
   ▼
Kafka Topic: thelook.events.simulated
   │
   ▼
SimulatorConsumerService (simulator_consumer.py)
   │  polls continuously, marks 'consumed', deduplicates on message_id,
   │  validates against Gold dimensions, upserts stream.kafka_simulator_hourly,
   │  marks 'processed' (or 'failed'), then commits Kafka offsets
```

- **No Streamlit long-lived threads**: Streamlit only reads/writes PostgreSQL control/telemetry state; the controller and consumer run in their own independent Docker containers (`kafka-simulator` and `kafka-consumer`) and continue running even if Streamlit is closed or Airflow is stopped.
- **How to Start, Pause, Resume, and Stop**:
  1. Open **08 Real-Time Activity** in Streamlit (`uv run streamlit run streamlit_app/app.py`).
  2. Click **Start** (optionally checking *Continue from last saved checkpoint* to pick up from the previous run's position).
  3. Click **Pause** to stop publishing safely while keeping `(last_created_at, last_event_id)` in `stream.kafka_simulator_runs`.
  4. Click **Resume** to continue streaming from that exact checkpoint without duplicate processing (`message_id` deduplication + committed Kafka offsets).
  5. Click **Stop** to shut down the active session cleanly (or finalize immediately if the controller is offline).
- **Monitoring Producer & Consumer**: Live heartbeats in `stream.kafka_simulator_heartbeats` report Producer/Controller and Consumer health, error details, published/consumed/processed/error counts, last publish/consume timestamps, last processed event, and current checkpoint.
- **Single-instance safety**: A PostgreSQL unique partial index (`uq_active_kafka_simulator_run`) and a committed session-level advisory lock (`94827101`) ensure only one simulation and one controller run at a time without leaving connections `idle in transaction`.

### Controlled Database Initialization & Deadlock Fix
- **Root cause of the previous deadlock**: `ensure_simulator_objects(engine)` previously ran `CREATE UNIQUE INDEX IF NOT EXISTS` (`ShareLock` on `stream.kafka_simulator_runs`) and `ALTER TABLE stream.kafka_simulator_messages ADD COLUMN IF NOT EXISTS ...` (`AccessExclusiveLock`) on every Streamlit page load/rerun and on `request_start_simulation()`, while the active controller and consumer held `RowExclusiveLock` on those tables in opposite order (`messages` → `runs`). Additionally, `acquire_singleton_lock()` left a session `idle in transaction`, and controller/consumer wrote `SIM_MESSAGES` rows without consistent `message_id` ordering.
- **How it is fixed**:
  1. **Read-only Streamlit dashboard**: `08_Real_Time_Activity.py` and `get_simulator_dashboard_snapshot()` execute `SELECT` queries only and never trigger DDL or schema initialization on page loads, button clicks, or `@st.fragment` refreshes.
  2. **Controlled schema initialization**: `ensure_simulator_objects(engine)` runs only at service startup (`SimulatorController.recover_on_startup()`, `SimulatorConsumerService.run_forever()`) or manually via `python -m depi_project.streaming.common`. It performs a read-only catalog check (`_is_simulator_schema_ready`) first and skips all DDL when tables, columns, and indexes already exist; when initialization is needed, it serializes with advisory lock `94827102` and `lock_timeout = '5s'`.
  3. **Deterministic DML lock ordering & bounded deadlock retries**: Controller and consumer sort batches by `message_id` (and `(date_key, hour, event_profile_key)`), follow a consistent table order (`SIM_AGG` → `SIM_MESSAGES` → `SIM_RUNS` → `STATE`), commit advisory-lock transactions immediately, and use `run_with_deadlock_retry()` (rollback before retry, re-raising if exhausted).

---

## 5. How dbt Builds Analytical Models

Inside `depi_dbt/depi_analytics_new/models/`:
- `sources.yml` declares the `silver` and `gold` tables.
- 10 SQL models (`vw_orders`, `vw_monthly_sales`, `vw_category_performance`, `vw_brand_performance`, `vw_product_performance`, `vw_customer_activity`, `vw_customer_segments`, `vw_age_group_revenue`, `vw_sales_by_location`, `vw_inventory_status`) use `{{ source(...) }}` and `{{ ref(...) }}` to materialize clean PostgreSQL views in the `gold` schema.
- `schema.yml` defines 58 data quality tests (`not_null`, `unique`, `accepted_values`, `relationships`).

---

## 6. How Machine Learning Predictions Are Generated

1. **Saved Models (`models/`)**:
   - **Customer Churn**: Logistic Regression pipeline (`model.pkl`, threshold `0.491`).
   - **Revenue Forecasting**: Linear Regression & Random Forest (`model.skops`).
   - **Profit Forecasting**: Linear Regression & Random Forest (`models/exported/*.joblib`, exported once via `scripts/export_profit_models.py`).
   - **Customer Segmentation**: K-Means RFM pipeline (`model.skops`, 4 clusters).
2. **Batch Runner (`src/depi_project/ml/runner.py`)**:
   - Reads Gold tables via `depi_project.etl.gold.load_ml_datasets()`.
   - Reuses shared feature builders (`build_monthly_series`, `add_forecast_lag_features`, `build_forecast_dataframe`).
   - Writes batch predictions to `reports/ml_predictions/*.parquet`.
3. **Interactive Inference (`streamlit_app/services/*_service.py`)**:
   - Loads the exact same saved artifacts with `@st.cache_resource` (never retraining on page load) and validates user inputs with `streamlit_app/utils/validation.py`.

---

## 7. How Streamlit Displays Results

`streamlit_app/app.py` configures navigation across 8 pages:
- **01 Command Center** & **03 Business Intelligence** & **07 Inventory Intelligence**: Query Gold tables and dbt views via `data_service.py` and `inventory_service.py` with parameterized SQL (`add_in_clause` in `database.py`).
- **02 Data Explorer**: Safely inspects Gold tables/views with server-side pagination and column/identifier validation.
- **04 Machine Learning Lab**: Interactive inference + historical backtest comparison + PCA cluster visualization.
- **05 Pipeline Architecture** & **06 Pipeline Monitoring**: System topology, Airflow API/logs, dbt metadata, Parquet inventory, and table freshness.
- **08 Real-Time Activity**: Continuous Kafka Simulator control panel + live auto-refreshing `@st.fragment` telemetry.

---

## 8. How Docker Compose Connects Services

[`airflow/docker-compose.yaml`](../airflow/docker-compose.yaml) runs 6 services on a shared network:

| Service | Role |
|:--|:--|
| `postgres` | Airflow metadata database |
| `airflow-webserver` | Airflow UI & REST API (`localhost:8080`) |
| `airflow-scheduler` | Executes DAG tasks (`depi_notebooks_to_silver`) |
| `kafka` | Apache Kafka 3.9.0 KRaft broker (`kafka:9092` internal, `localhost:9094` host) |
| `kafka-simulator` | Runs `python -m depi_project.streaming.simulator_controller` |
| `kafka-consumer` | Runs `python -m depi_project.streaming.simulator_consumer` |

All containers reach the host PostgreSQL warehouse (`depi_db`) via `DB_HOST: host.docker.internal` and mount the repository at `/opt/airflow/project`.

### Starting the Project with Docker Compose
- **Full stack (Airflow + Kafka + Simulator)**:
  ```bash
  docker compose -f airflow/docker-compose.yaml up -d
  ```
- **Independent Simulator stack only (without Airflow)**:
  ```bash
  docker compose -f airflow/docker-compose.yaml up -d kafka kafka-simulator kafka-consumer
  ```
- **Controlled Simulator schema initialization (optional manual step)**:
  ```bash
  uv run python -m depi_project.streaming.common
  ```
- **Streamlit UI**:
  ```bash
  uv run streamlit run streamlit_app/app.py
  ```
