<div align="center">

<img src="docs/images/hero.svg" alt="DataForge — DEPI E-Commerce Data Warehouse, from raw commerce data to trusted analytics" width="100%"/>

# DataForge — DEPI E-Commerce Data Warehouse

**A medallion data platform on PostgreSQL: notebook-based cleaning, an incremental Silver load, a galaxy-schema Gold layer, two isolated Kafka paths (a scheduled bridge and a continuous event simulator), ten tested dbt views, a three-page Power BI report, a leakage-safe churn benchmark, KMeans segmentation and revenue/profit forecasting tracked in MLflow, a batch ML prediction runner, a DataForge desktop control center, and a Streamlit analytics & ML platform.**

<p>
  <img src="https://img.shields.io/badge/Python-3.13-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python 3.13"/>
  <img src="https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white" alt="PostgreSQL"/>
  <img src="https://img.shields.io/badge/Apache_Airflow-2.10.5-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white" alt="Apache Airflow"/>
  <img src="https://img.shields.io/badge/Apache_Kafka-3.9.0-231F20?style=for-the-badge&logo=apachekafka&logoColor=white" alt="Apache Kafka"/>
  <img src="https://img.shields.io/badge/dbt-1.12-FF694B?style=for-the-badge&logo=dbt&logoColor=white" alt="dbt"/>
  <img src="https://img.shields.io/badge/Power_BI-3_pages-F2C811?style=for-the-badge&logo=powerbi&logoColor=black" alt="Power BI"/>
  <img src="https://img.shields.io/badge/Streamlit-6_pages-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white" alt="Streamlit"/>
  <img src="https://img.shields.io/badge/MLflow-3_experiments-0194E2?style=for-the-badge&logo=mlflow&logoColor=white" alt="MLflow"/>
  <img src="https://img.shields.io/badge/scikit--learn-1.9-F7931E?style=for-the-badge&logo=scikitlearn&logoColor=white" alt="scikit-learn"/>
  <img src="https://img.shields.io/badge/Apache_Parquet-50ABF1?style=for-the-badge&logo=apacheparquet&logoColor=white" alt="Apache Parquet"/>
  <img src="https://img.shields.io/badge/pytest-109_passing-2ea44f?style=for-the-badge&logo=pytest&logoColor=white" alt="109 tests passing"/>
  <img src="https://img.shields.io/badge/DataForge-desktop_control_center-1f6feb?style=for-the-badge&logo=gnome&logoColor=white" alt="DataForge desktop control center"/>
  <a href="https://github.com/nhahub/NHA-5-086/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/nhahub/NHA-5-086/ci.yml?branch=main&style=for-the-badge&logo=githubactions&logoColor=white&label=CI" alt="CI Status"/></a>
</p>

<p>
  <a href="#project-overview"><b>Overview</b></a> ·
  <a href="#system-architecture"><b>Architecture</b></a> ·
  <a href="#dataforge-desktop"><b>DataForge</b></a> ·
  <a href="#end-to-end-pipeline"><b>Pipeline</b></a> ·
  <a href="#database-architecture"><b>Data Model</b></a> ·
  <a href="#airflow-orchestration"><b>Airflow</b></a> ·
  <a href="#kafka-event-streaming"><b>Streaming</b></a> ·
  <a href="#dbt-analytics-models"><b>dbt</b></a> ·
  <a href="#power-bi-report"><b>Power BI</b></a> ·
  <a href="#installation-and-setup"><b>Setup</b></a> ·
  <a href="#testing-and-data-quality"><b>Quality</b></a>
</p>

</div>

> **Project boundary.** The repository starts at the **Bronze** schema in PostgreSQL. It does **not** ship the raw source dataset, a Bronze ingestion job, or credentials. Everything after Bronze is reproducible from the code and SQL in this repository. Both Kafka paths start later, from cleaned `silver.events`. The `models/` directory (training notebooks, MLflow store, serialized artifacts) and `cleaned_data/` are gitignored local artifacts; the code that produces and consumes them is committed.

<details>
<summary><b>Table of Contents</b></summary>

- [At a Glance](#at-a-glance)
- [Project Overview](#project-overview)
- [Business Problem](#business-problem)
- [Key Features](#key-features)
- [Technology Stack](#technology-stack)
- [System Architecture](#system-architecture)
- [DataForge Desktop Control Center](#dataforge-desktop)
- [End-to-End Data Pipeline](#end-to-end-pipeline)
- [Data Sources and Dataset Description](#data-sources)
- [Database Architecture](#database-architecture)
- [Medallion Layers](#medallion-layers)
- [Data Cleaning and Transformation](#cleaning--transformation)
- [Apache Airflow Orchestration](#airflow-orchestration)
- [Kafka Event Streaming](#kafka-event-streaming)
- [Continuous Kafka Simulator](#continuous-kafka-simulator)
- [dbt Analytics Models](#dbt-analytics-models)
- [Power BI Report](#power-bi-report)
- [ML Batch Prediction Runner](#ml-batch-runner)
- [Project Directory Structure](#project-directory-structure)
- [Installation and Setup](#installation-and-setup)
- [Environment Configuration](#environment-configuration)
- [How to Run the Project](#how-to-run)
- [Testing and Data Quality](#testing-and-data-quality)
- [Example Analytical Queries](#example-analytical-queries)
- [Project Results and Insights](#project-results-and-insights)
- [Learning Outcomes](#learning-outcomes)
- [Streamlit Analytics & ML Platform](#streamlit-platform)
- [Future Improvements](#future-improvements)
- [Contributors](#contributors)

</details>

---

<a id="at-a-glance"></a>
## At a Glance

| Dimension | Verified implementation |
|:--|:--|
| **Source** | 7 TheLook operational tables loaded into PostgreSQL `bronze` (Kaggle upload happens before the repository boundary) |
| **Cleaned data** | **3,343,644 rows** across 7 Parquet files (~187 MB) |
| **Silver** | 7 typed, deduplicated tables; incremental append by `MAX(primary key)` |
| **Streaming (scheduled)** | Kafka 3.9.0 topic `thelook.events`; the producer publishes up to `STREAM_BATCH_SIZE` (default **100,000**) new `silver.events` rows per run; the consumer aggregates them into `gold.fact_stream_events_hourly` |
| **Streaming (simulator)** | Isolated continuous replay path: topic `thelook.events.simulated`, group `depi-events-simulator`, lifecycle tables `stream.kafka_simulator_*`, controllable Start / Pause / Resume / Stop |
| **Gold** | **3 core fact tables + 6 conformed dimensions + 1 analytics view + 1 stream aggregate** |
| **Analytics** | **10 dbt models**, all materialized as views, with `sources.yml` and **58 schema tests** |
| **BI** | **3-page Power BI template**, 28 visuals, 19 DAX measures |
| **ML** | Churn benchmark (4 models), KMeans segmentation (`k=4`), revenue/profit forecasting (LR + RF), tracked in **MLflow**, plus a batch prediction runner writing `reports/ml_predictions/` |
| **Serving** | **DataForge desktop control center** + a Streamlit analytics & ML platform (6 registered pages plus 4 additional page modules) + Power BI template + MLflow-tracked model artifacts |
| **Orchestration** | Airflow DAG `depi_notebooks_to_silver` — **11 tasks**, daily at 02:00 Africa/Cairo |
| **Quality** | **109 pytest tests**; 7/7 primary-key and 9/9 foreign-key checks pass; dbt `not_null` / `unique` / `relationships` tests |
| **Stack** | Python 3.13 · PostgreSQL · Parquet · Airflow · Kafka · dbt · Power BI · Streamlit · Plotly · MLflow · scikit-learn · skops · DuckDB · GTK4/libadwaita |

<sub>Counts come from the local Parquet snapshot, the validation CSV reports, the dbt project, the Power BI template, and the test suite. “3.34M” refers to the seven cleaned source tables; the Gold view adds 79,894 derived customer-activity rows. Kafka moves a bounded batch in the scheduled path, so the stream aggregate has no fixed expected row count; the simulator replays historical events continuously into its own aggregate.</sub>

---

<a id="project-overview"></a>
## 🧭 Project Overview

This is an end-to-end **e-commerce analytics warehouse** built for the Digital Egypt Pioneers Initiative (DEPI), branded **DataForge**. Raw operational data from the **TheLook e-commerce dataset (Kaggle)** is extracted from PostgreSQL, cleaned and validated in notebooks, exported to Parquet, loaded incrementally into a Silver schema, and modeled into a Gold galaxy schema. Two isolated Kafka paths replay website events from Silver: a scheduled Airflow bridge that writes an hourly Gold aggregate, and a continuous simulator controlled from the UI. dbt, Power BI, MLflow-tracked ML models, a batch prediction runner, the DataForge desktop control center, and a Streamlit platform serve analytics and machine learning.

The design goal is not “move data from A to B.” It is to make every downstream number **traceable to a defined layer, a known grain, and a repeatable command**.

### What is implemented

- **Extraction** from seven `bronze` tables through a small, reusable SQLAlchemy loader.
- **Cleaning** in seven notebooks that profile, type-cast, normalize, and export Parquet.
- **Validation** in a dedicated notebook that writes schema, primary-key, foreign-key, and missing-value reports.
- **Incremental Silver loading** with per-table transactions, primary-key deduplication, and high-water-mark filtering.
- **Kafka event streaming** from `silver.events` into `gold.fact_stream_events_hourly`, orchestrated as a producer → topic → consumer chain.
- **A continuous Kafka event simulator** (`src/depi_project/streaming/simulator_*.py`) with Start / Pause / Resume / Stop control, checkpointing, heartbeats, deduplication, and an isolated topic/consumer group.
- **Dimensional modeling** in SQL: three core facts, six conformed dimensions, unknown members, an activity view, and a stream aggregate.
- **Analytics engineering** with ten dbt views, declared `sources.yml`, and a `schema.yml` test suite over the Gold layer.
- **Gold-to-ML loading** through `src/depi_project/etl/gold/loader.py`, which rebuilds the ML input datasets directly from Gold tables and views.
- **Machine learning with MLflow tracking**: a leakage-safe churn benchmark, RFM/KMeans customer segmentation, and revenue/profit forecasting.
- **A batch ML runner** (`src/depi_project/ml/runner.py`) that verifies saved artifacts and writes churn, forecast, and segmentation predictions to `reports/ml_predictions/`.
- **Business intelligence** through a documented three-page Power BI template.
- **A Streamlit platform** for executive KPIs, data exploration, BI, ML inference, architecture, monitoring, inventory, real-time activity, data quality, and model performance.
- **A DataForge desktop control center** (`desktop/dataforge_control_center.py`) for starting/stopping the Compose stack and opening the dashboard.
- **Orchestration** of the notebook → Parquet → Silver → Kafka path with Airflow.
- **Automated tests** for the cleaning library, connection factory, Bronze reader, Silver loader, Gold loader, ML runner, simulator, inventory analytics, and Streamlit services.

### What is intentionally not claimed

- There is **no Bronze ingestion script** and no raw data in the repository.
- The validation notebook **reports** issues; it does not fail the pipeline. Quality gates are on the roadmap.
- The Airflow DAG does **not** yet run validation, the Gold rebuild, dbt, Power BI refresh, or ML. It ends after the scheduled Kafka read.
- The scheduled Kafka path is a **bounded batch bridge**: one run moves at most `STREAM_BATCH_SIZE` rows (default 100,000), only `events` are streamed, and the hourly aggregate is not consumed by dbt, Power BI, or ML.
- The **continuous simulator** is an additional, isolated path. Its Kafka client `kafka-python-ng` is installed in the Airflow image but is **not declared in `pyproject.toml`**, so local runs need an explicit install; the simulator service definitions are not in the base Compose file, and the `08 Real-Time Activity` page is present but not registered in `streamlit_app/app.py`'s default navigation.
- The Power BI artifact is a **`.pbit` template**, not a `.pbix` with embedded data or a screenshot.
- dbt now has **`sources.yml` and 58 schema tests**, but still no snapshots or exposures.
- `models/` (training notebooks, MLflow store, artifacts) and `reports/ml_predictions/` are **generated/gitignored**, not committed. The DataForge desktop app targets **Linux/GNOME** (GTK4 + libadwaita).

These boundaries matter: they separate what the repository proves from what it merely proposes.

### Objectives

1. Turn normalized operational tables into a trustworthy analytical model.
2. Make the cleaning and loading process repeatable, inspectable, and testable.
3. Preserve meaning in nulls instead of hiding it with blanket imputation.
4. Model sales, inventory, and clickstream as separate fact processes sharing conformed dimensions.
5. Expose business concepts through dbt views rather than ad-hoc joins.
6. Exercise a bounded event-stream path with explicit delivery, batching, and idempotency semantics.
7. Produce a BI layer and an ML baseline that are honest about their limitations.

---

<a id="business-problem"></a>
## 💼 Business Problem

An e-commerce business accumulates data in separate operational tables: customers, orders, line items, products, inventory units, distribution centers, and website events. Each table has its own grain, its own null semantics, and its own quirks. Answering a simple executive question — *“Which categories drive profitable revenue, and which customers are disappearing?”* — requires joining half a dozen tables correctly and deciding which order statuses count.

That is where most reporting breaks down: every analyst rebuilds the same joins, applies a different filter, and produces a different number.

This project creates a **single modeled warehouse** where:

- Revenue, cost, and profit have one definition in `gold.fact_sales`.
- Customers, products, dates, locations, and event contexts have conformed dimensions.
- Inventory and clickstream stay at their true grain instead of being forced into a sales table.
- Analysts query named business concepts such as `vw_monthly_sales` and `vw_customer_segments`.
- Churn features are built from the same trusted model, with a strict time cutoff.

### Questions the warehouse is designed to answer

| Stakeholder question | Where it is answered |
|:--|:--|
| How are revenue, profit, and margin trending by month? | `gold.vw_monthly_sales` |
| Which categories, brands, and products perform best? | `gold.vw_category_performance`, `vw_brand_performance`, `vw_product_performance` |
| Who are the new, returning, loyal, and churned customers? | `gold.vw_customer_segments` |
| Which age groups drive revenue? | `gold.vw_age_group_revenue` |
| Where are customers and revenue concentrated? | `gold.vw_sales_by_location` |
| What is selling through, and what is sitting in stock? | `gold.vw_inventory_status` |
| How long does shipping and delivery take? | `gold.vw_orders` |
| How do visitors move through the funnel? | `gold.fact_events` + Power BI funnel |
| Which customers are likely to remain active? | `notebooks/customer_churn_prediction.ipynb` |

---

<a id="key-features"></a>
## ✨ Key Features

- **Medallion architecture with real boundaries** — raw Bronze, typed Silver, modeled Gold; each layer has a different storage and contract.
- **Reusable cleaning library** — `src/depi_project/cleaning/check.py` provides dataframe guards, type selectors, null/duplicate profiling, and numeric/categorical validity checks.
- **Incremental Silver loading** — each table has a natural key; the loader reads `MAX(key)`, filters newer rows, deduplicates, sorts, and appends in 10,000-row chunks inside a transaction.
- **Bounded Kafka event stream** — `silver.events` → `thelook.events` → `gold.fact_stream_events_hourly`, moving up to `STREAM_BATCH_SIZE` rows per run (default 100,000) with cursor tracking in `stream.state` and an offset commit only after the database write.
- **Continuous event simulator** — an isolated `thelook.events.simulated` replay path with Start/Pause/Resume/Stop, checkpoints, heartbeats, and message-level deduplication.
- **Galaxy schema, not a single wide table** — sales, inventory, and events have different grains and share six conformed dimensions.
- **Unknown-member handling** — `dim_date`, `dim_location`, `dim_user`, and `dim_product` include deliberate unknown rows so facts never break on missing references.
- **Validation as an artifact** — four CSV reports capture schema, primary-key, foreign-key, and missing-value evidence.
- **Ten dbt views** — business-facing SQL for revenue, customers, products, brands, geography, inventory, and orders.
- **Three-page Power BI report** — sales overview, customer churn, and website funnel, backed by 19 DAX measures.
- **Leakage-safe ML benchmark** — features stop at `2021-06-08`; the target describes the following 365 days.
- **MLflow-tracked model portfolio** — churn, segmentation, and revenue/profit forecasting models persisted as artifacts and reused for inference.
- **Streamlit analytics platform** — command center, data explorer, BI studio, ML lab (churn, forecasting, segmentation), architecture map, and pipeline monitoring, plus additional modules for inventory intelligence, real-time activity, data quality, and ML model performance.
- **DataForge desktop control center** — a native GTK4/libadwaita app that starts/stops the Compose stack, reports container and dashboard health, and opens the Streamlit UI.
- **Continuous Kafka simulator** — an on-demand replay of `silver.events` with Pause/Resume checkpoints, heartbeats, message-level deduplication, and a separate topic/consumer group from the scheduled pipeline.
- **Batch ML runner** — `ml/runner.py ensure` verifies/export saved models and `ml/runner.py predict` writes churn, forecast, and segmentation Parquet outputs plus a JSON summary.
- **Airflow orchestration** — seven notebook tasks fan in to a Parquet check, the Silver load, and a Kafka send/read pair.
- **109 automated tests** — fast unit tests with mocks and temporary Parquet files, plus ML runner, simulator, inventory, and Streamlit service/page tests.

---

<a id="technology-stack"></a>
## 🛠️ Technology Stack

| Layer | Technology | Role in this project |
|:--|:--|:--|
| **Language** | Python 3.13 | ETL, validation, ML, orchestration callables |
| **Source & warehouse** | PostgreSQL | `bronze`, `silver`, and `gold` schemas |
| **Source dataset** | TheLook e-commerce (Kaggle) | Seven operational tables uploaded to Bronze before the repo boundary |
| **DB access** | SQLAlchemy 2.1 · psycopg2 2.9 | Cached engine, transactions, typed SQL execution |
| **Data processing** | pandas 3.1 · NumPy | Cleaning, profiling, feature engineering |
| **Storage format** | Apache Parquet · PyArrow 26 | Columnar hand-off between notebooks and the loader |
| **Orchestration** | Apache Airflow 2.10.5 · LocalExecutor · Papermill | Headless notebook execution, Silver loading, and the Kafka send/read pair |
| **Event streaming** | Apache Kafka 3.9.0 · kafka-python-ng | Scheduled `silver.events` → `thelook.events` → `gold.fact_stream_events_hourly` bridge, plus a continuous simulator on `thelook.events.simulated` |
| **Transformations** | SQL + dbt Core 1.12.7 · dbt-postgres | Galaxy schema and ten analytics views |
| **BI** | Power BI Desktop · DAX | Three-page report template |
| **ML** | scikit-learn 1.9 · XGBoost 3.4 · skops · joblib | Churn benchmark, RFM/KMeans segmentation, revenue/profit forecasting, and batch inference |
| **ML tracking** | MLflow 3.18 · SQLite | Experiment tracking, metrics, and serialized model artifacts (`models/mlflow.db`) |
| **Serving app** | Streamlit 1.68 · Plotly 7.2 | Analytics & ML platform over the Gold schema (6 registered pages + 4 additional modules) |
| **Desktop app** | GTK4 · libadwaita · WebKitGTK (optional) | DataForge control center for Compose services and the dashboard |
| **Visualization** | Matplotlib · Seaborn | EDA and model evaluation figures |
| **Testing** | pytest 9.2 | 109 unit, integration, and service tests |
| **Containerization** | Docker · Docker Compose | Multi-service Airflow 2.10.5, metadata PostgreSQL 13, and Kafka 3.9.0 stack |
| **CI/CD** | GitHub Actions | Automated `pytest`, `dbt parse`, and Airflow `DagBag` verification |
| **Packaging** | uv · `pyproject.toml` | Reproducible Python environment |

<sub>The Airflow image deliberately pins `numpy==1.26.4`, `pandas==2.1.4`, and `pyarrow==19.0.0` for compatibility with the Airflow 2.10.5 base image. It also installs `kafka-python-ng`; that client is not listed in `pyproject.toml`, so local streaming runs need a separate install. The local `uv` environment uses the newer versions declared in `pyproject.toml`.</sub>

---

<a id="system-architecture"></a>
## 🏛️ System Architecture

<p align="center">
  <img src="docs/images/architecture.svg" alt="Platform architecture: Bronze source, Python/Parquet cleaning, Silver warehouse, Kafka event branch, Gold galaxy schema, and serving layer, with the Airflow boundary highlighted" width="100%"/>
</p>

### Components

| Component | Responsibility | Key artifact |
|:--|:--|:--|
| **Bronze** | System of record for raw operational tables | PostgreSQL `bronze` schema |
| **Cleaning notebooks** | Profile, cast, normalize, and export each table | `notebooks/*.ipynb`, `cleaned_data/*.parquet` |
| **Validation** | Audit schema, keys, relationships, and nulls | `validation/01_schema_validation.ipynb`, `validation/reports/*.csv` |
| **Silver loader** | Incrementally append new rows with deduplication | `src/depi_project/etl/silver/load_script.py` |
| **Kafka stream** | Move a bounded batch of new events from Silver through a topic and aggregate them into an hourly Gold table | `src/depi_project/streaming/` |
| **Gold SQL** | Build dimensions, facts, the activity view, and the stream aggregate | `sql/gold/galaxy_schema_etl.sql` |
| **dbt project** | Publish ten business-facing views | `depi_dbt/depi_analytics_new/models/*.sql` |
| **Gold → ML loader** | Rebuild ML input datasets from Gold tables and views | `src/depi_project/etl/gold/loader.py` |
| **ML + MLflow** | Churn benchmark, segmentation, and forecasting; track metrics and persist models | `models/*.ipynb`, `models/mlflow.db`, `models/mlruns/` (local/gitignored) |
| **ML batch runner** | Verify saved models and write batch predictions | `src/depi_project/ml/runner.py`, `reports/ml_predictions/` |
| **Power BI** | Three-page analytical report | `powerbi/customer_churn_depi.pbit` |
| **Streamlit platform** | Analytics & ML web application over Gold | `streamlit_app/app.py` + `streamlit_app/pages/` |
| **Continuous simulator** | Replay `silver.events` continuously with control and telemetry | `src/depi_project/streaming/simulator_*.py` |
| **DataForge desktop** | Start/stop Compose services and open the dashboard | `desktop/dataforge_control_center.py`, `scripts/dataforge-*.sh` |
| **Airflow** | Orchestrate notebook → Parquet → Silver → scheduled Kafka | `airflow/dags/depi_etl_dag.py` |

### The orchestration boundary

The diagram highlights two important distinctions:

1. **Airflow orchestrates cleaning, Silver loading, and the bounded Kafka branch.** The Gold rebuild, dbt run, Power BI refresh, ML training, and Streamlit serving remain explicit downstream steps — documented and reproducible, but not DAG tasks.
2. **Streaming is a branch, not a layer.** The producer reads `silver.events`, publishes to Kafka, and the consumer aggregates events into `gold.fact_stream_events_hourly`. Gold and every serving consumer still read the original `silver.events` path.

---

<a id="dataforge-desktop"></a>
## 🖥️ DataForge Desktop Control Center

DataForge ships a native Linux desktop app (`desktop/dataforge_control_center.py`, GTK4 + libadwaita) that wraps the Docker Compose stack and the Streamlit dashboard.

| Capability | Implementation |
|:--|:--|
| **Start services** | `scripts/dataforge-start.sh --services-only` runs `docker compose up -d` and waits for health checks |
| **Open dashboard** | `scripts/dataforge-start.sh --dashboard-only` launches Streamlit on `127.0.0.1:8501` and waits for `/_stcore/health` |
| **Status** | `scripts/dataforge-start.sh --status-json` reports container state, health, and dashboard readiness |
| **Stop** | `scripts/dataforge-stop.sh` stops the Streamlit process and the Compose project |
| **Embedded UI** | Optional WebKitGTK webview renders the Streamlit dashboard inside the app |
| **Desktop entry** | `dataforge.desktop` + `assets/logo_icon.png` |

Prerequisites: Docker + Compose, a project `.venv` with Streamlit (`uv sync`), and GTK4/libadwaita (WebKitGTK optional). The app is Linux/GNOME-oriented; on other platforms use the shell scripts or run the services manually.

---

<a id="end-to-end-pipeline"></a>
## 🔄 End-to-End Data Pipeline

```mermaid
flowchart LR
    A["PostgreSQL<br/>bronze · 7 tables"] --> B["7 cleaning<br/>notebooks"]
    B --> C["cleaned_data/*.parquet<br/>3,343,644 rows"]
    C --> D["Validation<br/>4 CSV reports"]
    C --> U["user_info.ipynb<br/>customer_activity.parquet"]
    C --> H["Power BI<br/>3 pages · 19 DAX measures"]
    U --> H
    C --> E["Silver loader<br/>MAX(pk) append"]
    E --> K["Kafka topic<br/>thelook.events"]
    K --> L["gold.fact_stream_events_hourly<br/>hourly aggregate"]
    E --> Q["Continuous simulator<br/>thelook.events.simulated"]
    Q --> R["stream.kafka_simulator_hourly<br/>lifecycle + hourly counts"]
    E --> F["Gold galaxy<br/>3 facts · 6 dims · 1 view · 1 stream agg"]
    F --> G["10 dbt views<br/>+ sources + tests"]
    F --> I["Gold → ML loader<br/>load_ml_datasets()"]
    I --> J["MLflow models<br/>churn · segmentation · forecasting"]
    J --> P["ML batch runner<br/>reports/ml_predictions/"]
    J --> S["Streamlit app<br/>+ DataForge desktop"]
    G --> S
    H --> S
```

### Stage-by-stage

| # | Stage | Input | Output | Implemented by |
|--:|:--|:--|:--|:--|
| 1 | **Extract** | `bronze` tables | pandas DataFrames | `load_table()` in `src/depi_project/etl/bronze/loader.py` |
| 2 | **Clean** | Raw DataFrames | `cleaned_data/*.parquet` | Seven notebooks in `notebooks/` |
| 3 | **Validate** | Cleaned Parquet | `validation/reports/*.csv` | `validation/01_schema_validation.ipynb` |
| 4 | **Load Silver** | Parquet files | Typed, deduplicated `silver` tables | `python -m depi_project.etl.silver.load_script` |
| 5 | **Stream events (scheduled)** | `silver.events` | Hourly rows in `gold.fact_stream_events_hourly` | `depi_project.streaming.producer` → Kafka → `consumer` |
| 5b | **Simulate events (continuous)** | `silver.events` | Lifecycle rows + hourly counts in `stream.kafka_simulator_*` | `simulator_controller` → `thelook.events.simulated` → `simulator_consumer` |
| 6 | **Model Gold** | `silver` tables | 3 facts, 6 dimensions, 1 view, 1 stream aggregate | `sql/gold/galaxy_schema_etl.sql` |
| 7 | **Publish marts** | `gold` tables | 10 dbt views + dbt tests | `dbt run`, `dbt test` |
| 8 | **Train & track** | Gold tables/views | Churn, segmentation, and forecasting models logged to MLflow | `models/*.ipynb`, `notebooks/customer_churn_prediction.ipynb`, `scripts/export_profit_models.py` |
| 9 | **Batch predict** | Gold + saved artifacts | Churn/forecast/segmentation Parquet + JSON summary | `python -m depi_project.ml.runner predict` |
| 10 | **Serve** | Gold + Parquet + MLflow artifacts | BI pages, Streamlit platform, DataForge desktop, churn benchmark | Power BI template, `streamlit_app/app.py`, `desktop/dataforge_control_center.py` |

### Expected checkpoints

| Object | Expected rows | Verified in |
|:--|------:|:--|
| `silver.events` | 2,420,738 | live warehouse |
| `gold.fact_stream_events_hourly` | one row per date / hour / event profile | Airflow task logs |
| `gold.fact_events` | 2,420,738 | SQL sanity check |
| `gold.fact_inventory` | 487,901 | SQL sanity check |
| `gold.fact_sales` | 180,952 | SQL sanity check |
| `gold.dim_user` | 100,001 | 100,000 users + Guest |
| `gold.dim_product` | 29,121 | 29,120 products + Unknown |
| `gold.vw_customer_activity` | 79,894 | SQL sanity check |

> **Gold is a full rebuild.** `galaxy_schema_etl.sql` begins with `DROP SCHEMA IF EXISTS gold CASCADE`. It is deterministic and reproducible, but it is not an incremental merge. Do not run it against a warehouse you cannot recreate.

---

<a id="data-sources"></a>
## 🗃️ Data Sources and Dataset Description

The source is the **TheLook e-commerce dataset**, a public Google Analytics-style dataset distributed on **Kaggle**, exposed as seven tables in PostgreSQL’s `bronze` schema. The original Kaggle CSV → Bronze upload happened **before** the repository boundary and is documented in `docs/FULL_PROJECT_WALKTHROUGH.md`. The cleaned snapshot covers orders from **12 January 2019 to 8 June 2022**. The repository does not include raw data files or an ingestion job for Bronze.

The Kafka branch does not read Bronze. It replays rows that have already been cleaned and loaded into `silver.events`.

| Table | Rows | Columns | Grain | Key columns |
|:--|------:|------:|:--|:--|
| `events` | 2,420,738 | 14 | One website event | `id`, `session_id`, `user_id`, `event_type` |
| `inventory_items` | 487,901 | 12 | One physical inventory unit | `id`, `product_id`, `sold_at`, `cost` |
| `order_items` | 180,952 | 7 | One line item in an order | `id`, `order_id`, `product_id`, `sale_price` |
| `orders` | 124,923 | 8 | One order | `order_id`, `user_id`, `status`, lifecycle timestamps |
| `users` | 100,000 | 12 | One registered customer | `id`, `age`, `gender`, `traffic_source` |
| `products` | 29,120 | 8 | One product | `id`, `brand`, `category`, `cost`, `retail_price` |
| `distribution_centers` | 10 | 2 | One fulfillment center | `id`, `name` |
| **Total** | **3,343,644** | | | |

### What the data contains

- **Customers** with age, gender, city/state/country, postal code, and acquisition source.
- **Orders** with status (`Shipped`, `Complete`, `Processing`, `Cancelled`, `Returned`) and created/shipped/delivered/returned timestamps.
- **Line items** with sale price and links to product and inventory unit.
- **Products** with brand, category, department, cost, retail price, and distribution center.
- **Inventory units** with acquisition cost and sold timestamp.
- **Website events** with event type, browser, traffic source, URI, session, sequence number, and optional user ID.

### Nulls are part of the meaning

The validation report documents five columns with missing values. They are not all defects:

- `events.user_id` is **46.43% null** — these are guest sessions, explicitly labeled `user_type = 'guest'` during cleaning.
- `orders.returned_at` is **89.94% null** — most orders are never returned.
- `orders.delivered_at` is **65.10% null** and `orders.shipped_at` is **34.96% null** — the order is still in an earlier lifecycle state.
- `inventory_items.sold_at` is **62.91% null** — the unit has not been sold; `is_sold = 0` captures that.

> **Additional DDL.** `sql/silver/create/schema.sql` also defines `customer_reviews` and a legacy `customer_activity` table. Neither is loaded by the current Python loader, and neither exists in the live Silver schema. Customer activity is computed in Gold as `gold.vw_customer_activity`. Separately, the streaming modules create `stream.state` at runtime, and `sql/gold/galaxy_schema_etl.sql` creates `gold.fact_stream_events_hourly` for the Kafka consumer.

---

<a id="database-architecture"></a>
## 🗄️ Database Architecture

<p align="center">
  <img src="docs/images/galaxy_schema.svg" alt="Gold galaxy schema: fact_sales, fact_inventory, and fact_events sharing six conformed dimensions" width="100%"/>
</p>

### Schema map

| Schema | Objects | Created by | Notes |
|:--|:--|:--|:--|
| `bronze` | 7 tables | External source load | Assumed prerequisite |
| `silver` | 7 loaded tables | Silver loader | Optional typed DDL in `sql/silver/create/schema.sql` |
| `stream` | `state` | Streaming producer/consumer | Cursors and Kafka offsets |
| `gold` | 3 facts, 6 dimensions, 1 view, 1 stream aggregate | `galaxy_schema_etl.sql` | Full rebuild |
| `gold` (dbt) | 10 views | `dbt run` | Target schema configured in the dbt profile |

### Fact tables — what happened

| Fact | Grain | Measures | Rows |
|:--|:--|:--|------:|
| `gold.fact_sales` | One order item | `sale_price`, `cost`, `profit` | 180,952 |
| `gold.fact_inventory` | One inventory unit | `cost`, `available`, `is_sold` | 487,901 |
| `gold.fact_events` | One website event | `event_ts`, `sequence_number` | 2,420,738 |
| `gold.fact_stream_events_hourly` | One date × hour × event profile | `event_count` | Varies (Kafka consumer) |

### Dimension tables — the who, what, where, when

| Dimension | Business meaning | Notable attributes |
|:--|:--|:--|
| `gold.dim_date` | Calendar spine | day, month, quarter, year, weekday |
| `gold.dim_user` | Customer profile | age group, gender, acquisition source, location key |
| `gold.dim_product` | Product catalog | brand, category, department, retail price, cost |
| `gold.dim_location` | Geography | city, state, country, postal code |
| `gold.dim_distribution_center` | Fulfillment center | center name |
| `gold.dim_event_profile` | Event context | event type × browser × traffic source |

### The stream aggregate

`gold.fact_stream_events_hourly` is an hourly aggregate of streamed events: one row per `(date_key, hour, event_profile_key)` with an `event_count`. It is created by `sql/gold/galaxy_schema_etl.sql` and populated by the Kafka consumer, not by the core Gold inserts. It is not joined into the core facts, dbt views, Power BI, or ML. `stream.state` stores the producer cursor (`last_created_at`, `last_id`) and the consumer offset so each run resumes where the previous one stopped. A Gold rebuild recreates this table empty but does not reset `stream.state`, so reset the consumer offset (or replay with `rebuild_consumer`) if you need to refill it.

### Modeling decisions

- **Galaxy over a single star.** Sales, inventory, and events are different business processes with different grains. They share dimensions without being forced into one fact table.
- **Surrogate keys.** Facts join dimensions on integer keys (`user_key`, `product_key`, `date_key`, `location_key`, `dc_key`, `event_profile_key`), not business IDs.
- **Degenerate dimensions.** `order_id`, `inventory_item_id`, and `session_id` stay on the fact where they belong.
- **Unknown members where they are needed.** `dim_date`, `dim_location`, `dim_user`, and `dim_product` include `-1` rows. `dim_distribution_center` and `dim_event_profile` do not; the fact inserts use inner joins against them, so an unmatched inventory unit or event is excluded rather than keyed to a fake member.
- **Derived profit.** `profit = sale_price − COALESCE(inventory_unit_cost, product_cost)`. The actual inventory unit cost is preferred; the product catalog cost is the fallback.
- **One activity view.** `gold.vw_customer_activity` aggregates first/last order dates, recency, and an `is_active` flag per customer at the fixed reference date `2022-06-08`.
- **One stream aggregate.** `gold.fact_stream_events_hourly` counts streamed events per date, hour, and event profile. It is populated by the Kafka consumer and kept outside the core facts.

### Why the date keys are integers

`dim_date.date_key` is `YYYYMMDD` (for example, `20220608`). It is compact, human-readable, and inexpensive to join. Unknown or missing lifecycle dates map to `-1`. The calendar is generated from the minimum and maximum dates present across users, orders, inventory, and events — not a hard-coded range.

---

<a id="medallion-layers"></a>
## 🥉🥈🥇 Medallion Layers

<p align="center">
  <img src="docs/images/medallion.svg" alt="Medallion architecture: Bronze raw source, Silver typed and deduplicated, Gold modeled galaxy schema" width="100%"/>
</p>

| Layer | Storage | Objects | Scale | Guarantee | Implemented by |
|:--|:--|:--|:--|:--|:--|
| 🥉 **Bronze** | PostgreSQL `bronze` | 7 source tables | 3,343,644 rows | Raw, untouched operational data | External prerequisite (TheLook Kaggle upload) |
| 🥈 **Silver** | PostgreSQL `silver` | 7 loaded tables | 3,343,644 rows | Typed, deduplicated, analysis-safe; events feed the Kafka branch | `load_script.py`, `streaming/` |
| 🥇 **Gold** | PostgreSQL `gold` | 3 facts + 6 dims + 1 view + 1 stream aggregate | 3,089,591 fact rows | Conformed keys, query-ready model | `galaxy_schema_etl.sql` |
| 📊 **Serving** | PostgreSQL views + BI/ML apps | 10 dbt views, 3 BI pages, 4 ML models, 6 Streamlit pages | — | Business concepts, not raw joins | dbt, Power BI, scikit-learn, MLflow, Streamlit |

### The layer contract

1. **Bronze is immutable in this repository.** Nothing writes back to it.
2. **Silver is the first reusable dataset.** IDs are strings, dates are timestamps, duplicates are removed by primary key, and rows are appended only after the current maximum key. The high-water mark is compared as text, so the loader assumes monotonically ordered source keys; that holds for this snapshot but is not a general watermark.
3. **Silver also owns the stream source.** The Kafka branch reads `silver.events` and writes an hourly aggregate in Gold; it does not copy events back into Silver.
4. **Gold is the only warehouse layer consumers should query.** It owns the dimensional model, conformed keys, and business measures.
5. **dbt does not re-clean data.** It publishes views over `gold.*`; the warehouse remains the source of truth.

> `customer_activity.parquet` is generated by `notebooks/user_info.ipynb` for the Power BI report and is not part of the seven-table Silver load. In the warehouse, customer activity is derived in Gold.

---

<a id="cleaning--transformation"></a>
## 🧹 Data Cleaning and Transformation

Each source table has a dedicated notebook. The notebooks are intentionally narrative: they profile the data, show decisions, and export a stable Parquet contract.

| Notebook | Transformations | Output |
|:--|:--|:--|
| `distribution_centers.ipynb` | Cast `id` to string; drop `latitude`, `longitude`, `_ingested_at` | `distribution_centers.parquet` |
| `users.ipynb` | Cast `id`; build `full_name` from first + last name; drop names, coordinates, `_ingested_at` | `users.parquet` |
| `products.ipynb` | Cast IDs; fill missing `name`/`brand` with `Unknown`; drop `sku`, `_ingested_at`; round prices to 2 decimals | `products.parquet` |
| `inventory_items.ipynb` | Cast IDs; drop `product_sku`, `_ingested_at`; round cost/retail price; replace empty strings with `N/A`; derive `available` per product | `inventory_items.parquet` |
| `orders.ipynb` | Cast IDs; drop `gender`, `_ingested_at`; check date ordering; retain lifecycle timestamps | `orders.parquet` |
| `order_items.ipynb` | Cast IDs; drop `_ingested_at`; round `sale_price`; check date ordering; drop duplicated date columns because `orders` owns them | `order_items.parquet` |
| `events.ipynb` | Cast IDs; derive `user_type` (`registered` vs `guest`); drop `_ingested_at` | `events.parquet` |
| `user_info.ipynb` | Aggregate first/last order date and days since last order per purchasing customer | `customer_activity.parquet` (auxiliary) |

`events.parquet` feeds both the Silver loader and, indirectly, the Kafka producer: the producer selects from the already-loaded `silver.events` table.

### Cross-cutting rules

- **Types before semantics.** IDs become strings; prices are rounded; date columns stay timestamps so the Gold layer can build date keys.
- **Nulls are not blanket-filled.** Guest events, unreturned orders, and unsold inventory remain null and are interpreted in context.
- **Duplicates are profiled, then removed at load.** The notebooks report duplicates; the Silver loader drops duplicate primary keys with `keep="last"`.
- **Date-order checks are diagnostics.** The orders and order-items notebooks count violations (`created > shipped`, `shipped > delivered`, `delivered > returned`) but do not rewrite dates. The output is evidence, not silent correction.
- **Auxiliary output is not loaded.** `temp.parquet` contains a 26-row product subset for inspection and is intentionally excluded from `TABLES` in the loader.

### Reusable validation toolkit

`src/depi_project/cleaning/check.py` exposes small, composable checks:

```python
from depi_project.cleaning.check import (
    check_dataframe, numerical_data, categorical_data,
    check_missing_values, check_duplicates, check_data_type,
    numeric_validity_checks, categorical_validity_checks,
    validate_dataframe,
)

validate_dataframe(df)                         # full profile
numeric_validity_checks(df, ["sale_price"])    # positivity constraints
```

The functions raise `TypeError` for non-DataFrames and print structured reports. They are covered by 39 unit tests.

---

<a id="airflow-orchestration"></a>
## 🌬️ Apache Airflow Orchestration

<p align="center">
  <img src="docs/images/airflow_dag.svg" alt="Airflow DAG: seven notebook tasks fan in to check_parquet_files, then load_silver, then the Kafka send/read pair" width="100%"/>
</p>

### DAG configuration

| Setting | Value |
|:--|:--|
| **DAG ID** | `depi_notebooks_to_silver` |
| **Location** | `airflow/dags/depi_etl_dag.py` |
| **Schedule** | `0 2 * * *` (daily at 02:00) |
| **Timezone** | `Africa/Cairo` |
| **Start date** | `2026-11-01` |
| **Catch-up** | Disabled |
| **Executor** | `LocalExecutor` |
| **Max active tasks** | 3 |
| **Retries** | 1, with a 2-minute delay |
| **Tasks** | 11 — 7 notebooks, Parquet check, Silver load, Kafka send, Kafka read |
| **Tags** | `depi`, `etl` |

### Tasks and dependencies

```text
run_users ─┐
run_products ─┤
run_distribution_centers ─┤
run_inventory_items ─┼──> check_parquet_files ──> load_silver
run_orders ─┤                                      │
run_order_items ─┤                                 ▼
run_events ─┘                              send_to_kafka ──> read_from_kafka
```

Each notebook is executed with **Papermill** against `/opt/airflow/project/notebooks`; executed copies are written to `notebooks/runs/{ds}/`. The check task fails if any of the seven expected Parquet files is missing or empty. The load task invokes `main()` from the Silver loader. The final two tasks invoke the streaming producer and consumer: the producer publishes one batch of new `silver.events` rows, and the consumer aggregates them into `gold.fact_stream_events_hourly`. The read task requires `gold.dim_date`, `gold.dim_event_profile`, and the aggregate table to exist, so build Gold before triggering the Kafka branch.

### What the DAG does not do

The DAG stops after the Kafka read. It does **not** run `user_info.ipynb`, validation, the Gold SQL rebuild, dbt, Power BI refresh, or ML training. This is deliberate scope, not an implied workflow. Extending it is a roadmap item.

### Running Airflow locally

The Docker Compose stack builds an Airflow 2.10.5 image with the pinned notebook dependencies and runs a single-node Apache Kafka 3.9.0 broker alongside Airflow. The base compose file sets `DB_HOST=host.docker.internal` and mounts the repository at `/opt/airflow/project`. Airflow containers reach Kafka at `kafka:9092`; the broker exposes `localhost:9094` to the host.

The base environment block does not forward the other `DB_*` variables. A ready-to-use override is included:

```bash
# From the repository root
cp docs/airflow-compose.override.example.yml airflow/docker-compose.override.yaml
cd airflow
docker compose up -d --build
```

The override forwards the root `.env` into the webserver, scheduler, and init containers. Open **http://localhost:8080**. The compose defaults create a local `airflow` user; change the default credentials for anything beyond local development.

> The DAG is paused at creation (`DAGS_ARE_PAUSED_AT_CREATION=true`). Unpause it in the UI or trigger it manually after the first run.

---

<a id="kafka-event-streaming"></a>
## 🔀 Kafka Event Streaming

The repository includes a **bounded event-stream branch** built on Apache Kafka. It is deliberately small and inspectable: one producer, one topic, two consumers (live and rebuild), one hourly aggregate table, and one state table for cursors and offsets.

```mermaid
flowchart LR
    S["silver.events<br/>2,420,738 rows"] -->|"producer<br/>next batch by (created_at, id)"| T["Kafka topic<br/>thelook.events"]
    T -->|"consumer group<br/>depi-events-hourly"| D["gold.fact_stream_events_hourly<br/>hourly upsert"]
    T -.->|"rebuild group<br/>depi-events-hourly-rebuild"| D
    ST["stream.state<br/>producer cursor + consumer offset"] -.-> S
```

### Stream configuration

| Setting | Default | Where it is defined |
|:--|:--|:--|
| **Topic** | `thelook.events` | `KAFKA_TOPIC` in `streaming/common.py` |
| **Bootstrap (inside Compose)** | `kafka:9092` | `KAFKA_BOOTSTRAP` |
| **Bootstrap (from the host)** | `localhost:9094` | Compose external listener |
| **Producer cursor** | `stream.state` row `producer` | `streaming/producer.py` |
| **Consumer group** | `depi-events-hourly` | `streaming/consumer.py` |
| **Rebuild consumer group** | `depi-events-hourly-rebuild` | `streaming/rebuild_consumer.py` |
| **Batch size** | `100,000` rows | `STREAM_BATCH_SIZE` (default in `streaming/common.py`) |
| **Source** | `silver.events` | `streaming/common.py` |
| **Target** | `gold.fact_stream_events_hourly` | created by `sql/gold/galaxy_schema_etl.sql` |
| **State** | `stream.state` | created at runtime by `ensure_objects` |

### Producer

`src/depi_project/streaming/producer.py`:

1. Reads the `producer` cursor (`last_created_at`, `last_id`) from `stream.state`; it is empty on the first run.
2. Selects the next `STREAM_BATCH_SIZE` rows (default 100,000) from `silver.events` where `created_at IS NOT NULL`, ordered by `(created_at, id)`.
3. Serializes the rows as JSON, keyed by event `id`, and publishes them to `thelook.events` with `acks="all"` and three retries.
4. Flushes the producer, then saves the last `(created_at, id)` as the new cursor. The cursor advances only after Kafka confirms the batch.

On an empty state table the first run starts at the oldest events; it does not jump to the newest. Replaying the full 2.42M-event table therefore takes many scheduled runs.

> `id` is text, but the producer orders by `(created_at, id)`, so the cursor is event-time based with `id` as a tie-breaker. This is safer than the text-only `MAX(primary key)` cursor used by the Silver loader.

### Consumer

`src/depi_project/streaming/consumer.py`:

1. Subscribes to `thelook.events` with group `depi-events-hourly`, `auto_offset_reset="earliest"`, and `enable_auto_commit=False`.
2. Drains the messages available within the 10-second timeout and keeps only offsets greater than the `consumer` offset stored in `stream.state`.
3. Converts `created_at` to UTC and derives `event_date` and `hour`.
4. Loads `gold.dim_date` and `gold.dim_event_profile` and joins them to the events; an unmatched event raises an error instead of being dropped.
5. Aggregates the batch into `(date_key, hour, event_profile_key)` counts.
6. Upserts the counts into `gold.fact_stream_events_hourly` (adding to any existing `event_count`) and stores the maximum offset in `stream.state` in the **same database transaction**.
7. Commits the Kafka offsets only after that transaction succeeds.

The effective contract is **at-least-once delivery with a state-table guard against double counting**: the aggregate and the stored offset move together, so a retry after a successful database commit but a failed Kafka commit is filtered out by `stream.state` instead of being added twice. The Kafka group offset is not the authority; `stream.state` is.

### Rebuild consumer

`src/depi_project/streaming/rebuild_consumer.py` uses the same logic with a separate group (`depi-events-hourly-rebuild`) and a separate state row (`consumer_rebuild`). Because it reads from `earliest` and adds to the aggregate, run it only when you intend to rebuild the aggregate from the topic (for example, after truncating `gold.fact_stream_events_hourly`); running it alongside the live consumer would double-count events. To replay again, delete the `consumer_rebuild` row from `stream.state` first.

### Running the stream locally

Start Kafka from the Compose stack, install the client in the local environment, and point the bootstrap at the host listener:

```bash
cd airflow
docker compose up -d kafka
cd ..

uv pip install kafka-python-ng
export KAFKA_BOOTSTRAP=localhost:9094

# Requires silver.events rows, the Gold dimensions, and the aggregate table
uv run python -m depi_project.streaming.producer
uv run python -m depi_project.streaming.consumer

# Optional replay into an empty aggregate table
uv run python -m depi_project.streaming.rebuild_consumer
```

Build Gold first: the consumer reads `gold.dim_date` and `gold.dim_event_profile` and writes `gold.fact_stream_events_hourly`, all created by the Gold SQL in Step 5. Inside the Airflow stack, the same modules run with the default `kafka:9092` bootstrap; no extra environment variable is needed.

### Scope and limitations

- Only `events` are streamed; orders, products, and inventory are not.
- Each producer run moves at most one batch (`STREAM_BATCH_SIZE`, default 100,000 rows), selected by `(created_at, id)`.
- The consumer drains whatever the broker has available within the 10-second timeout; it is not batch-limited like the producer.
- The consumer requires the Gold dimensions and aggregate table. The Airflow DAG's `read_from_kafka` task runs before the Gold rebuild, so build Gold before triggering the DAG.
- The Airflow services do not declare a Kafka health dependency; start the broker before triggering the DAG.
- The topic is auto-created by the broker; the Compose file does not declare partitions or retention explicitly.
- `gold.fact_stream_events_hourly` is not consumed by dbt, Power BI, or the ML notebook.
- The scheduled producer/consumer pair has no dedicated unit tests, and `kafka-python-ng` is not in `pyproject.toml` (the simulator tests exist, but require the client and PostgreSQL).

---

<a id="continuous-kafka-simulator"></a>
## 🎛️ Continuous Kafka Simulator

In addition to the scheduled Airflow bridge, the repository includes a **continuous, on-demand event simulator** that replays historical `silver.events` rows in real time. It is fully isolated from the scheduled pipeline so the two never interfere.

| Aspect | Scheduled bridge | Continuous simulator |
|:--|:--|:--|
| **Source** | `silver.events` | `silver.events` |
| **Topic** | `thelook.events` | `thelook.events.simulated` |
| **Consumer group** | `depi-events-hourly` | `depi-events-simulator` |
| **Checkpoints** | `stream.state` (`producer`, `consumer`) | `stream.kafka_simulator_runs` + `stream.state` (`simulator_consumer`) |
| **Target** | `gold.fact_stream_events_hourly` | `stream.kafka_simulator_messages` + `stream.kafka_simulator_hourly` |
| **Trigger** | Airflow DAG | Start/Pause/Resume/Stop commands from the UI or DB |
| **Modules** | `producer.py`, `consumer.py` | `simulator_controller.py`, `simulator_consumer.py`, `simulator_state.py` |

### How it works

1. **Controller** (`simulator_controller.py`) reads the active run from `stream.kafka_simulator_runs`, fetches the next chunk of `silver.events` in `(created_at, id)` order, publishes JSON payloads to `thelook.events.simulated`, and advances the checkpoint after Kafka confirms the batch.
2. **Consumer** (`simulator_consumer.py`) polls the simulator topic, records a `consumed` state, deduplicates on `message_id` (`simulation_id:event_id`), validates events against `gold.dim_date` and `gold.dim_event_profile`, upserts hourly counts into `stream.kafka_simulator_hourly`, marks messages `processed` (or `failed`), and commits Kafka offsets only after the database transaction.
3. **State helpers** (`simulator_state.py`) manage the command queue, heartbeat upserts, lifecycle counts, recent runs, and error diagnostics.
4. **Single-instance safety** uses a PostgreSQL advisory lock plus a unique partial index, and deterministic batch ordering with bounded deadlock retries (`run_with_deadlock_retry`).

Each event preserves both timestamps: `event_timestamp` (the original `created_at`) and `published_at` (when the simulator sent it), with `consumed_at` / `processed_at` added downstream. The Streamlit **08 Real-Time Activity** page renders live heartbeats, counts, and checkpoints.

### Running it locally

```bash
uv pip install kafka-python-ng
uv run python -m depi_project.streaming.common      # ensure stream.* objects
uv run python -m depi_project.streaming.simulator_controller
uv run python -m depi_project.streaming.simulator_consumer
```

Build the Gold dimensions first: the consumer joins `gold.dim_date` and `gold.dim_event_profile`. The simulator modules are present, but the base `airflow/docker-compose.yaml` does not yet define dedicated `kafka-simulator` / `kafka-consumer` services, and `08 Real-Time Activity` is not registered in `streamlit_app/app.py`'s default navigation — launch the modules directly or add them to Compose/navigation.

---

<a id="dbt-analytics-models"></a>
## 📈 dbt Analytics Models

<p align="center">
  <img src="docs/images/dbt_lineage.svg" alt="dbt lineage: ten views over the gold schema, with the customer activity chain highlighted" width="100%"/>
</p>

The dbt project lives in `depi_dbt/depi_analytics_new`. All ten models are materialized as **views** (`+materialized: view`), and the live warehouse keeps them in the `gold` schema.

| Model | Business question | Dependencies |
|:--|:--|:--|
| `vw_monthly_sales` | Revenue, profit, margin, AOV, and orders by month | `gold.fact_sales`, `gold.dim_date` |
| `vw_orders` | Order-level view with ship/deliver lead times and returns | `gold.fact_sales`, `gold.dim_user`, `gold.dim_date` |
| `vw_customer_activity` | First/last order, recency, and active flag per customer | `gold.fact_sales`, `gold.dim_user`, `gold.dim_date` |
| `vw_customer_segments` | New / Returning / Loyal / Churned segmentation | `ref('vw_customer_activity')`, `gold.fact_sales`, `gold.dim_user` |
| `vw_age_group_revenue` | Revenue share by age group | `ref('vw_customer_segments')`, `ref('vw_orders')` |
| `vw_category_performance` | Revenue, margin, and return rate by category | `gold.fact_sales`, `gold.dim_product` |
| `vw_product_performance` | Product-level revenue, profit, and returns | `gold.fact_sales`, `gold.dim_product` |
| `vw_brand_performance` | Brand-level revenue and margin | `gold.fact_sales`, `gold.dim_product` |
| `vw_sales_by_location` | Geographic revenue and customer distribution | `gold.fact_sales`, `gold.dim_user`, `gold.dim_location` |
| `vw_inventory_status` | Sell-through and in-stock cost by center/category | `gold.fact_inventory`, `gold.dim_distribution_center`, `gold.dim_product` |

### Dependency style

`models/sources.yml` declares the `silver` and `gold` source tables, so models resolve their base relations through `source('gold', ...)`; the two customer views also chain through `ref('vw_customer_activity')` and `ref('vw_orders')`. `models/schema.yml` adds **58 data-quality tests** (`not_null`, `unique`, `accepted_values`, and `relationships`).

### Important semantic note

The dbt marts aggregate **all** `gold.fact_sales` rows. They do not filter `Cancelled` or `Returned` statuses. Power BI applies its own Revenue measure filter (`NOT order_items[status] IN { "Cancelled", "Returned" }`). If you compare a dbt revenue total to a Power BI card, expect the difference to come from that status policy.

### Running dbt

dbt is not pinned in `pyproject.toml`. Install it separately, then point it at the warehouse with the example profile:

```bash
uv tool install dbt-postgres
cp docs/dbt-profiles.example.yml ~/.dbt/profiles.yml
# Edit ~/.dbt/profiles.yml if your host/port differ.

set -a && source .env && set +a
cd depi_dbt/depi_analytics_new
dbt debug
dbt run
dbt test
dbt docs generate && dbt docs serve
```

`docs/dbt-profiles.example.yml` uses `env_var()` for credentials and sets `schema: gold`, matching the live warehouse. The profile itself is not committed.

> The project now includes `sources.yml` and a `schema.yml` test suite, but still has no snapshots, seeds, macros, exposures, or source-freshness checks.

---

<a id="power-bi-report"></a>
## 📊 Power BI Report

<p align="center">
  <img src="docs/images/powerbi_report_map.svg" alt="Power BI report map: Sales Overview, Customer Churn, and Website Funnel pages" width="100%"/>
</p>

The report is shipped as **`powerbi/customer_churn_depi.pbit`**, a Power BI template. The full build documentation and DAX appendix are in **`powerbi/Customer_Churn_PowerBI_Documentation.docx`**.

| Page | Visuals | Focus |
|:--|------:|:--|
| **Sales Overview** | 11 | Revenue, orders, AOV, top brands/categories/products/customers, order status |
| **Customer Churn** | 13 | Recency groups, churn by source/age/signup year, new users, delivery, quarterly revenue |
| **Website Funnel** | 4 | Event funnel, traffic sources, monthly visits, conversion rate |

### Report model

- **8 cleaned Parquet tables**: `events`, `distribution_centers`, `inventory_items`, `customer_activity`, `order_items`, `orders`, `products`, `users`.
- **Date table**: 1 January 2019 – 31 December 2022, with year, month, quarter, and year-month columns.
- **Key Measures table**: **19 DAX measures**, including Revenue, Orders, AOV, Profit, Margin %, Churn Rate, Repeat Customer Rate, Never-Ordered %, Sessions, Conversion Rate, and delivery-day measures.
- **Relationships**: `order_items` is the sales fact; `orders`, `users`, `products`, `inventory_items`, and `distribution_centers` form the surrounding model. The `inventory_items → products` relationship is inactive to avoid two paths; `users → Date` (signup date) is also inactive, and no committed measure activates it with `USERELATIONSHIP`.

### Verified headline metrics

| Metric | Value |
|:--|:--|
| Orders in the cleaned snapshot | **124,923** |
| Buyers with at least one order | **79,894** |
| Churn rate (last order > 90 days before 8 June 2022) | **66.27%** |
| Repeat customer rate (2+ orders) | **37.5%** |
| Registered users who never ordered | **20.11%** |
| At-risk customers (last order 31–90 days ago) | **13,639** |
| Website conversion rate (sessions with a purchase) | **26.57%** |
| Average delivery time (date difference) | **3.9 days** (0–8) |

### Opening and refreshing the report

1. Run `notebooks/user_info.ipynb` to create `cleaned_data/customer_activity.parquet` if it is not already present.
2. Confirm all eight Parquet files exist in `cleaned_data/`.
3. Open `customer_churn_depi.pbit` in Power BI Desktop.
4. In **Transform data → Data source settings**, replace the template’s hard-coded Windows folder with your local `cleaned_data` folder.
5. Refresh the report.

> The repository contains a **template**, not a `.pbix` with embedded data. The accompanying documentation refers to a `.pbix`; the committed file is `customer_churn_depi.pbit`. The report reads the cleaned Parquet exports used by the Silver load, plus `customer_activity.parquet` for the churn page; it does not query the Gold schema. There are no committed dashboard screenshots; the image above is a structure map, not a screenshot.

---

<a id="ml-batch-runner"></a>
## 🤖 ML Batch Prediction Runner

`src/depi_project/ml/runner.py` turns the saved model artifacts into repeatable batch outputs from the Gold warehouse.

| Command | What it does |
|:--|:--|
| `python -m depi_project.ml.runner ensure` | Verifies the core saved artifacts (churn, segmentation, revenue models) and exports the profit models via `scripts/export_profit_models.py` only when missing (or with `--force-retrain`) |
| `python -m depi_project.ml.runner predict` | Builds features from Gold, loads the saved models, and writes batch predictions |

```bash
uv run python -m depi_project.ml.runner ensure
uv run python -m depi_project.ml.runner predict
```

Outputs are written to `reports/ml_predictions/`:

| File | Content |
|:--|:--|
| `churn_predictions.parquet` | Per-customer churn probability and predicted label |
| `forecast_backtest.parquet` | Held-out monthly revenue/profit backtest and model predictions |
| `segmentation_predictions.parquet` | RFM features and KMeans cluster assignment |
| `latest_ml_summary.json` | Row counts, churn rate/threshold, next-month forecast, cluster counts |

The runner reuses the exact feature builders from the notebooks (8 churn features, 18 forecast features, 3 RFM features) and never retrains on a normal run. It needs the `models/` artifacts and a populated Gold schema; `models/` is gitignored, so it must exist locally.

---

<a id="project-directory-structure"></a>
## 🗂️ Project Directory Structure

```text
NHA-5-086/
│
├── airflow/                         # Orchestration stack
│   ├── dags/depi_etl_dag.py         # 7 notebooks -> check -> Silver -> Kafka
│   ├── docker-compose.yaml          # Airflow 2.10.5 + Kafka 3.9.0
│   ├── Dockerfile                   # Pinned notebook + Kafka client deps
│   └── config/, plugins/, logs/
│
├── assets/                          # DataForge logos (PNG + SVG)
├── desktop/
│   └── dataforge_control_center.py  # GTK4/libadwaita control center
│
├── depi_dbt/depi_analytics_new/     # dbt project
│   ├── dbt_project.yml              # name, profile, view materialization
│   └── models/
│       ├── sources.yml              # silver + gold source declarations
│       ├── schema.yml               # 58 data-quality tests
│       └── vw_*.sql                 # 10 analytics views
│
├── docs/
│   ├── ARCHITECTURE.md              # Current architecture guide
│   ├── PROJECT_GUIDE.md             # Friendly walkthrough
│   ├── FULL_PROJECT_WALKTHROUGH.md  # End-to-end narrative + team roles
│   ├── data-cleaning-and-silver-layer.md  # Cleaning + Silver deep dive
│   ├── dbt-profiles.example.yml     # Profile template (schema: gold)
│   ├── airflow-compose.override.example.yml
│   ├── Data Forge Final pres.pptx   # Final presentation
│   ├── Project_Infographic.pdf      # One-page infographic
│   └── images/                      # README diagrams (SVG)
│
├── models/                          # ML notebooks + MLflow (gitignored, local)
│   ├── Customer churn.ipynb         # Churn models + interactive prediction
│   ├── Customer_Segmentation.ipynb  # RFM + KMeans
│   ├── Ecommernce.ipynb             # Revenue/profit forecasting
│   ├── mlflow.db                    # MLflow SQLite tracking store
│   ├── mlruns/                      # MLflow artifacts
│   └── exported/                    # Exported profit/churn models (generated)
│
├── notebooks/
│   ├── distribution_centers.ipynb
│   ├── users.ipynb
│   ├── products.ipynb
│   ├── inventory_items.ipynb
│   ├── orders.ipynb
│   ├── order_items.ipynb
│   ├── events.ipynb
│   ├── user_info.ipynb              # customer_activity.parquet
│   └── customer_churn_prediction.ipynb
│
├── powerbi/
│   ├── customer_churn_depi.pbit     # 3-page report template
│   └── Customer_Churn_PowerBI_Documentation.docx
│
├── reports/                         # Committed EDA / ML figures (PNG)
│   └── ml_predictions/              # Batch runner outputs (generated)
│
├── scripts/
│   ├── dataforge-start.sh           # Start Compose services / dashboard
│   ├── dataforge-stop.sh            # Stop services and dashboard
│   ├── export_profit_models.py      # One-time profit model exporter
│   └── export_churn_model.py        # Export the churn pipeline for inference
│
├── sql/
│   ├── silver/create/schema.sql     # Reference DDL (9 tables; 7 loaded)
│   └── gold/
│       ├── galaxy_schema_etl.sql    # Dimensions, facts, view, checks
│       └── galaxy_schema.svg        # Original schema diagram
│
├── src/depi_project/
│   ├── cleaning/check.py            # Validation helpers
│   ├── dbconnection/connection.py   # Cached SQLAlchemy engine
│   ├── etl/
│   │   ├── bronze/loader.py         # Schema-qualified reader
│   │   ├── silver/load_script.py    # Incremental Parquet -> Silver
│   │   └── gold/loader.py           # Gold -> ML datasets
│   ├── ml/runner.py                 # Batch ML verification + prediction
│   └── streaming/
│       ├── common.py                # Topic, bootstrap, batch size, state DDL
│       ├── producer.py              # silver.events -> thelook.events
│       ├── consumer.py              # thelook.events -> gold.fact_stream_events_hourly
│       ├── hourly_consumer.py       # Shared hourly aggregation logic
│       ├── rebuild_consumer.py      # Replay topic into the aggregate
│       ├── simulator_controller.py  # Continuous simulated producer
│       ├── simulator_consumer.py    # Continuous simulated consumer
│       └── simulator_state.py       # Commands, heartbeats, telemetry
│
├── streamlit_app/                   # Analytics & ML platform
│   ├── app.py                       # Streamlit entry point (6 registered pages)
│   ├── pages/                       # 01-06 + 07 Inventory, 08 Real-Time,
│   │                                #   09 Data Quality, 12 ML Performance
│   ├── services/                    # data, database, churn, forecasting,
│   │                                #   segmentation, inventory, monitoring,
│   │                                #   simulator, airflow
│   ├── components/, utils/, styles/
│   └── .streamlit/config.toml
│
├── tests/                           # 109 pytest tests
├── validation/
│   ├── 01_schema_validation.ipynb
│   └── reports/                     # 4 committed CSV audit reports
│
├── .github/workflows/ci.yml         # pytest + dbt parse + DAG import check
├── cleaned_data/                    # Generated Parquet (gitignored)
├── .env.example
├── .python-version                  # 3.13
├── dataforge.desktop                # Linux desktop entry
├── pyproject.toml
├── uv.lock
└── README.md
```

---

<a id="installation-and-setup"></a>
## 🚀 Installation and Setup

### Prerequisites

| Requirement | Why |
|:--|:--|
| **Python 3.13+** | Declared in `pyproject.toml` |
| **[uv](https://docs.astral.sh/uv/)** | Installs the project and locked dependencies |
| **PostgreSQL** | Must contain the `bronze` schema; hosts Silver and Gold |
| **JupyterLab** | Runs the cleaning and validation notebooks; not a declared project dependency, install as shown below |
| **dbt-postgres** *(optional)* | Builds the ten analytics views |
| **Docker + Compose** *(optional)* | Runs the Airflow stack and the Kafka broker |
| **kafka-python-ng** *(optional)* | Runs the producer/consumer and simulator outside the Airflow image |
| **GTK4 + libadwaita** *(optional, Linux)* | Runs the DataForge desktop control center (WebKitGTK optional for the embedded dashboard) |
| **Power BI Desktop** *(optional, Windows)* | Opens and refreshes the `.pbit` report |

### 1 · Clone and install

```bash
git clone https://github.com/nhahub/NHA-5-086.git
cd NHA-5-086

uv sync
uv pip install jupyterlab ipykernel
uv run python -m ipykernel install --user --name depi --display-name "Python (depi)"
mkdir -p cleaned_data
```

`cleaned_data/` is gitignored, so a fresh clone does not contain it. The notebooks and Power BI refresh expect the directory to exist.

> JupyterLab is not declared in `pyproject.toml`, so `uv sync` does not install it. The two install commands above add it to the project environment and register a `Python (depi)` kernel; select that kernel in JupyterLab. Re-run them if you recreate the environment.

### 2 · Configure the database connection

```bash
cp .env.example .env
```

Edit `.env`:

```env
DB_HOST=localhost
DB_PORT=5432
DB_NAME=depi_db
DB_USER=your_username
DB_PASSWORD=your_password
```

Verify the connection:

```bash
uv run python -m depi_project.dbconnection.connection
# Connected: 1
```

### 3 · Prepare the warehouse

The repo assumes the `bronze` schema is already populated. It does not include a Bronze loader, and it does not contain the source rows.

- **Silver**: created automatically by the loader (`CREATE SCHEMA IF NOT EXISTS silver`, then `to_sql`).
- **Gold**: created by `sql/gold/galaxy_schema_etl.sql`.
- **Optional typed Silver DDL**: `sql/silver/create/schema.sql` can pre-create typed tables. It also defines `customer_reviews` and a legacy `customer_activity` table that the current loader does not populate.

```bash
# Optional: pre-create the Silver tables with explicit PostgreSQL types
set -a && source .env && set +a
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
     -f sql/silver/create/schema.sql
```

### 4 · Optional services

- **dbt**: install `dbt-postgres` and copy `docs/dbt-profiles.example.yml` to `~/.dbt/profiles.yml`.
- **Airflow + Kafka**: copy `docs/airflow-compose.override.example.yml` to `airflow/docker-compose.override.yaml`. The Compose stack includes both the Airflow services and a single-node Kafka broker.
- **Streaming client**: `uv pip install kafka-python-ng` for local producer/consumer runs. The Airflow image already includes it.
- **Power BI**: no installation in the repo; open the `.pbit` in Power BI Desktop.

---

<a id="environment-configuration"></a>
## ⚙️ Environment Configuration

### Python / ETL / Airflow

| Variable | Required | Example | Used by |
|:--|:--|:--|:--|
| `DB_HOST` | Yes | `localhost` | SQLAlchemy engine; Airflow override sets `host.docker.internal` |
| `DB_PORT` | Yes | `5432` | SQLAlchemy engine |
| `DB_NAME` | Yes | `depi_db` | SQLAlchemy engine |
| `DB_USER` | Yes | `your_username` | SQLAlchemy engine |
| `DB_PASSWORD` | Yes | `your_password` | SQLAlchemy engine |

`.env` is ignored by git; `.env.example` contains placeholders only. No credentials, tokens, or private hosts are committed.

### Kafka streaming (optional)

| Variable | Default | Used by |
|:--|:--|:--|
| `KAFKA_BOOTSTRAP` | `kafka:9092` | Producer and consumer |
| `KAFKA_TOPIC` | `thelook.events` | Producer and consumer |
| `STREAM_BATCH_SIZE` | `100000` | Scheduled producer |

The defaults target the Compose network. From the host, set `KAFKA_BOOTSTRAP=localhost:9094`. These variables are read directly by `streaming/common.py` and are not listed in `.env.example`. The continuous simulator uses `KAFKA_BOOTSTRAP` too, with its topic (`thelook.events.simulated`) and consumer group (`depi-events-simulator`) defined as constants rather than environment variables.

### dbt

The dbt profile is separate from `.env`. The example profile reads `DB_*` through `env_var()` and sets `schema: gold`:

```bash
set -a && source .env && set +a
```

### Airflow

The base compose file sets `DB_HOST=host.docker.internal` so containers can reach a PostgreSQL instance on the Docker host. The override example forwards the remaining `DB_*` variables from the root `.env` via `env_file`. Kafka settings use the Compose defaults (`kafka:9092`, `thelook.events`, batch size 100,000) and need no override.

### Power BI

The report has no environment file. Its Parquet source path is configured in **Data source settings** inside Power BI Desktop.

---

<a id="how-to-run"></a>
## ▶️ How to Run the Project

### Option A — Manual pipeline (recommended for first run)

#### Step 1 · Clean the source tables

```bash
uv run jupyter lab notebooks/
```

Run these seven notebooks, in any order (they all read from `bronze`):

1. `distribution_centers.ipynb`
2. `users.ipynb`
3. `products.ipynb`
4. `inventory_items.ipynb`
5. `orders.ipynb`
6. `order_items.ipynb`
7. `events.ipynb`

Then run `user_info.ipynb` to create `cleaned_data/customer_activity.parquet` for Power BI. Do **not** run `customer_churn_prediction.ipynb` yet; it needs the Gold layer.

#### Step 2 · Validate the cleaned files

```bash
uv run jupyter lab validation/01_schema_validation.ipynb
```

Expected output: four CSV reports in `validation/reports/`.

#### Step 3 · Load Silver incrementally

```bash
uv run python -m depi_project.etl.silver.load_script
```

The loader creates the `silver` schema, reads each Parquet file, deduplicates by primary key, filters rows after `MAX(pk)`, and appends in 10,000-row chunks. Re-running it against the same Parquet snapshot is safe.

> A missing Parquet file is skipped with a console message, not an exception. In the Airflow path, `check_parquet_files` is what turns a missing or empty output into a failure.

#### Step 4 · Stream events through Kafka (optional)

The producer needs a running broker and the local client:

```bash
cd airflow
docker compose up -d kafka
cd ..

uv pip install kafka-python-ng
export KAFKA_BOOTSTRAP=localhost:9094

uv run python -m depi_project.streaming.producer
uv run python -m depi_project.streaming.consumer
```

Each pair of runs moves up to `STREAM_BATCH_SIZE` events (default 100,000) into `gold.fact_stream_events_hourly`. The producer only needs `silver.events`, but the consumer also needs the Gold dimensions and aggregate table. If Gold does not exist yet, run the Gold SQL from Step 5 before the consumer (or run only the producer now and the consumer after Step 5). This step is optional; skip it if you only need the warehouse.

> The Airflow image already includes `kafka-python-ng` and uses `kafka:9092`. The install and export above are only for running the modules from the host.

#### Step 4b · Replay events with the continuous simulator (optional)

After Gold exists, the simulator can replay `silver.events` continuously into its own topic and tables:

```bash
uv pip install kafka-python-ng
export KAFKA_BOOTSTRAP=localhost:9094
uv run python -m depi_project.streaming.common
uv run python -m depi_project.streaming.simulator_controller
uv run python -m depi_project.streaming.simulator_consumer
```

Control Start/Pause/Resume/Stop from the `08 Real-Time Activity` page (once registered in the app navigation) or by writing commands to `stream.kafka_simulator_runs`.

#### Step 5 · Build the Gold galaxy schema

```bash
set -a && source .env && set +a
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
     -f sql/gold/galaxy_schema_etl.sql
```

> This drops and recreates `gold`. It is a full rebuild, not an incremental merge. The script ends with sanity-check queries comparing row counts to expected values.

#### Step 6 · Build the dbt views (optional)

```bash
set -a && source .env && set +a
cd depi_dbt/depi_analytics_new
dbt debug
dbt run
dbt test
```

#### Step 7 · Verify

```bash
uv run pytest tests/ -v
# 109 passed
```

#### Step 8 · Run batch ML predictions (optional)

```bash
uv run python -m depi_project.ml.runner ensure
uv run python -m depi_project.ml.runner predict
# outputs in reports/ml_predictions/
```

#### Step 9 · Serve

- Open `powerbi/customer_churn_depi.pbit`, update the Parquet folder, and refresh.
- Run `notebooks/customer_churn_prediction.ipynb` for the churn benchmark.
- Launch the Streamlit platform (requires the Gold schema and ML artifacts):

```bash
uv run streamlit run streamlit_app/app.py
# http://localhost:8501
```

- Or launch the DataForge desktop control center (Linux/GNOME):

```bash
python3 desktop/dataforge_control_center.py
# or: ./scripts/dataforge-start.sh --services-only
#     ./scripts/dataforge-start.sh --dashboard-only
```

### Option B — Airflow

```bash
cp docs/airflow-compose.override.example.yml airflow/docker-compose.override.yaml
cd airflow
docker compose up -d --build
```

Open **http://localhost:8080**, unpause `depi_notebooks_to_silver`, and trigger a run. The DAG executes the seven cleaning notebooks, checks the Parquet outputs, loads Silver, and runs the Kafka send/read pair. It does not run validation, Gold, dbt, Power BI, or ML.

> `docker compose up -d --build` starts the Kafka service as well. The DAG uses `kafka:9092`; no host port is required inside the stack.

### Monitoring, logs, stopping, and troubleshooting

```bash
# Check container health and inspect service logs (from airflow/)
cd airflow
docker compose ps
docker compose logs -f airflow-scheduler airflow-webserver
docker compose logs -f kafka

# Stop containers while preserving metadata and Kafka volumes
docker compose down

# Stop containers and remove named volumes (resets Airflow DB and Kafka topic data)
docker compose down -v
```

- **Execution artifacts**: Airflow task logs are written under `airflow/logs/`, and Papermill saves executed per-run notebooks under `notebooks/runs/{ds}/`.
- **Container cannot connect to host PostgreSQL**: confirm PostgreSQL on the host is listening on the Docker bridge address (`listen_addresses` and `pg_hba.conf`) and that `airflow/docker-compose.override.yaml` is copied from `docs/airflow-compose.override.example.yml`.
- **Linux volume permission errors in Airflow**: set `AIRFLOW_UID=$(id -u)` in `airflow/.env` before starting the stack.
- **Host Kafka commands fail to connect or import `kafka`**: install `kafka-python-ng` locally (`uv pip install kafka-python-ng`) and export `KAFKA_BOOTSTRAP=localhost:9094` (use `kafka:9092` only inside the Compose network).
- **`dbt debug` / `dbt run` fails on credentials**: confirm `~/.dbt/profiles.yml` was copied from `docs/dbt-profiles.example.yml` and `.env` is exported (`set -a && source .env && set +a`).

### Execution checklist

| Checkpoint | Expected result |
|:--|:--|
| Connection | `Connected: 1` |
| Cleaning | 7 Parquet files in `cleaned_data/` |
| Validation | 4 CSV reports in `validation/reports/` |
| Silver | 7 tables; `silver.events` = 2,420,738 rows |
| Stream | `gold.fact_stream_events_hourly` gains hourly rows per run |
| Simulator | `stream.kafka_simulator_hourly` gains hourly rows while a run is active |
| Gold | 3 facts + 6 dimensions + `vw_customer_activity` + stream aggregate |
| dbt | 10 views + 58 tests pass in the target schema |
| ML runner | `reports/ml_predictions/` contains churn, forecast, and segmentation outputs |
| Tests | 109 passed |
| Power BI | 3 pages refresh successfully |
| Streamlit | 6 registered pages render at `http://localhost:8501` (4 more page modules included) |

---

<a id="testing-and-data-quality"></a>
## 🧪 Testing and Data Quality

### Automated tests

```bash
uv run pytest tests/ -v
```

| Test module | Focus | Tests |
|:--|:--|------:|
| `test_cleaning.py` | Type guards, selectors, null/duplicate/validity checks | 39 |
| `test_silver_loader.py` | Incremental filtering, dedupe, ordering, schema creation, full load | 14 |
| `test_streamlit_app.py` | Input validation, ML parity, SQL services, page smoke tests | 14 |
| `test_kafka_simulator.py` | Simulator config, serialization, controller lifecycle, dedup, deadlock retry, read-only dashboard | 12 |
| `test_inventory_intelligence.py` | Inventory analytics queries and validation | 10 |
| `test_gold_loader.py` | Gold → ML dataset queries and error handling | 7 |
| `test_ml_runner.py` | Model verification, feature builders, prediction outputs | 6 |
| `test_connection.py` | Engine configuration, defaults, caching, `pool_pre_ping` | 4 |
| `test_bronze_loader.py` | Schema-qualified source reads and empty-table behavior | 3 |
| **Total** | | **109** |

The cleaning, Bronze, Silver, Gold loader, ML runner, and simulator unit tests use mocks and temporary files; **no live database is required** for the core unit suite. Streamlit service/page and simulator integration tests that touch PostgreSQL require a configured warehouse, and the simulator tests also require `kafka-python-ng`.

### Continuous integration

`.github/workflows/ci.yml` runs on every push to `main` or `test-actions`, on pull requests, and on manual dispatch. It uses three independent jobs:

| Job | What it verifies |
|:--|:--|
| **Python tests** | `uv sync --locked --dev`, then `uv run pytest tests -v` |
| **dbt parse** | Installs `dbt-postgres`, loads the example profile, and parses the ten models without a database |
| **Airflow DAG check** | Builds the Airflow image, migrates the metadata database, and asserts the DAG loads without import errors |

The workflow never connects to the warehouse, Power BI, or Kafka. It also does not run the notebooks or the producer/consumer.

### Validation reports

<p align="center">
  <img src="docs/images/data_quality.svg" alt="Data quality scorecard: schema 6/7, primary keys 7/7, foreign keys 9/9, and top missing columns" width="100%"/>
</p>

| Check | Report | Result |
|:--|:--|:--|
| **Schema contract** | `schema_report.csv` | 6/7 tables match exactly* |
| **Primary keys** | `primary_key_report.csv` | 7/7 valid — 0 nulls, 0 duplicates |
| **Foreign keys** | `foreign_key_report.csv` | 9/9 relationships — 0 orphans |
| **Missing values** | `missing_values_report.csv` | 5 columns with missing values, documented |

<sub>*`inventory_items` intentionally adds the derived `available` column; that is the only schema mismatch.</sub>

### ML-specific validation

The churn notebook does more than train models:

- Asserts the extracted schema and one-row-per-customer grain.
- Cross-checks every aggregate against an independent item-grain query.
- Confirms the target matches `gold.vw_customer_activity` for every extracted customer.
- Rejects near-deterministic leakage (`max |corr(feature, target)| < 0.95`).
- Uses IQR detection but caps at the 1st/99th percentiles rather than deleting customers.
- Runs stratified 80/20 holdout plus 5-fold cross-validation.
- Tunes thresholds on out-of-fold training predictions, never on the test set.
- Compares against a majority-class baseline.

### What is not tested

- dbt has schema tests, but no source-freshness checks, snapshots, or exposures.
- No integration test that runs the full pipeline against PostgreSQL.
- The date-order checks in the orders notebooks print counts; they do not fail the run.
- Power BI measures are documented but not automatically tested.
- The Airflow DAG is not covered by an end-to-end test.
- The scheduled Kafka producer/consumer pair has no dedicated unit tests; the continuous simulator has unit/integration tests, but CI only checks that the DAG imports and does not install `kafka-python-ng`.

---

<a id="example-analytical-queries"></a>
## 🔎 Example Analytical Queries

<details>
<summary><b>💰 Monthly revenue, profit, and margin</b></summary>

```sql
SELECT
    dd.year,
    dd.month,
    dd.month_name,
    COUNT(DISTINCT fs.order_id) AS orders,
    SUM(fs.sale_price)          AS revenue,
    SUM(fs.profit)              AS profit,
    ROUND(SUM(fs.profit) / NULLIF(SUM(fs.sale_price), 0) * 100, 2) AS margin_pct
FROM gold.fact_sales fs
JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
GROUP BY dd.year, dd.month, dd.month_name
ORDER BY dd.year, dd.month;
```
</details>

<details>
<summary><b>🏷️ Category performance with return rate</b></summary>

```sql
SELECT
    dp.department,
    dp.category,
    COUNT(*) AS items_sold,
    SUM(fs.sale_price) AS revenue,
    SUM(fs.profit)     AS profit,
    ROUND(SUM(fs.profit) / NULLIF(SUM(fs.sale_price), 0) * 100, 2) AS margin_pct,
    ROUND(
        COUNT(*) FILTER (WHERE fs.returned_date_key > 0)::numeric
        / NULLIF(COUNT(*), 0) * 100, 2
    ) AS return_rate_pct
FROM gold.fact_sales fs
JOIN gold.dim_product dp ON dp.product_key = fs.product_key
GROUP BY dp.department, dp.category
ORDER BY revenue DESC;
```
</details>

<details>
<summary><b>🧑‍🤝‍🧑 Customer segments (after <code>dbt run</code>)</b></summary>

```sql
SELECT
    segment,
    COUNT(*)        AS customers,
    SUM(orders)     AS total_orders,
    SUM(revenue)    AS total_revenue,
    SUM(profit)     AS total_profit
FROM gold.vw_customer_segments
GROUP BY segment
ORDER BY total_revenue DESC;
```
</details>

<details>
<summary><b>🔀 Website funnel and conversion</b></summary>

```sql
WITH sessions AS (
    SELECT
        fe.session_id,
        BOOL_OR(ep.event_type = 'purchase') AS purchased
    FROM gold.fact_events fe
    JOIN gold.dim_event_profile ep
      ON ep.event_profile_key = fe.event_profile_key
    GROUP BY fe.session_id
)
SELECT
    COUNT(*) AS sessions,
    COUNT(*) FILTER (WHERE purchased) AS purchasing_sessions,
    ROUND(
        COUNT(*) FILTER (WHERE purchased)::numeric
        / NULLIF(COUNT(*), 0) * 100, 2
    ) AS conversion_pct
FROM sessions;
```
</details>

<details>
<summary><b>🏬 Inventory sell-through by distribution center</b></summary>

```sql
SELECT
    dc.name AS distribution_center,
    dp.category,
    COUNT(*) AS total_units,
    SUM(fi.is_sold) AS sold_units,
    COUNT(*) - SUM(fi.is_sold) AS in_stock_units,
    ROUND(SUM(fi.is_sold)::numeric / NULLIF(COUNT(*), 0) * 100, 2) AS sold_pct
FROM gold.fact_inventory fi
JOIN gold.dim_distribution_center dc ON dc.dc_key = fi.dc_key
JOIN gold.dim_product dp             ON dp.product_key = fi.product_key
GROUP BY dc.name, dp.category
ORDER BY sold_pct DESC;
```
</details>

---

<a id="project-results-and-insights"></a>
## 📌 Project Results and Insights

### Business results

| Gold sales snapshot (excluding Cancelled and Returned) | Value |
|:--|------:|
| Revenue | **$8,067,638.52** |
| Profit | **$4,185,710.91** |
| Margin | **51.88%** |
| Average order value | **$86.17** |

| Finding | Evidence |
|:--|:--|
| **Retention is the dominant problem.** About two in three buyers have not ordered in the 90 days before the snapshot. | Power BI churn measure: 66.27% |
| **There is a recoverable segment.** 13,639 buyers last ordered 31–90 days ago and can still be targeted before they churn. | Power BI at-risk measure |
| **A fifth of registered users never buy.** 20.11% of registered accounts have no order. | 20.11% never-ordered measure |
| **Repeat purchasing is limited.** Roughly 37.5% of buyers have two or more orders. | Power BI repeat measure |
| **The funnel is wide at the top.** 680,952 sessions and 180,952 purchasing sessions produce a 26.57% session-level conversion rate. | Events snapshot + Power BI measure |
| **Delivery is not the bottleneck.** Delivered orders take about 3.9 days on average (0–8 days). | Power BI delivery measures |
| **Acquisition source is not a strong churn differentiator.** Churn stays between 65.2% and 66.6% across all five acquisition sources. | Gold sales + user data |

### Machine learning results

The committed benchmark compares four classifiers on customer-level features built from orders **before 2021-06-08**:

| Model | Accuracy | ROC-AUC | PR-AUC | F1 (active) |
|:--|------:|------:|------:|------:|
| Logistic Regression | 0.553 | 0.576 | 0.391 | 0.456 |
| Decision Tree | 0.573 | 0.574 | 0.398 | 0.430 |
| **Random Forest** | **0.584** | **0.585** | **0.418** | **0.424** |
| XGBoost | 0.574 | 0.572 | 0.411 | 0.418 |

<sub>Values read from the committed `reports/model_comparison.png`; the figure is generated by the notebook. Random Forest leads on accuracy, ROC-AUC, and PR-AUC in this run.</sub>

**Interpretation, stated carefully:** a ROC-AUC around 0.58 is a **weak ranking signal**, not a production-ready churn model. The value of the notebook is the methodology: a strict feature cutoff, independent aggregation checks, 5-fold CV, out-of-fold threshold tuning, a majority-class baseline, and feature importance that is consistent with customer behavior. The top features in the committed run are `recency`, `total_profit`, `tenure_days`, `avg_order_value`, `total_revenue`, and `age`.

<p align="center">
  <img src="reports/model_comparison.png" alt="Model performance comparison across accuracy, F1, ROC-AUC, and PR-AUC" width="48%"/>
  <img src="reports/feature_importance.png" alt="Random Forest feature importance" width="48%"/>
</p>

### Segmentation, forecasting, and MLflow

Beyond the churn benchmark, `models/` contains two more ML families, all tracked in the local MLflow store (`models/mlflow.db`):

| Model family | Notebook | Details |
|:--|:--|:--|
| **Customer segmentation** | `models/Customer_Segmentation.ipynb` | RFM features → `log1p` → `StandardScaler` → `KMeans` (`k=4`); logs silhouette/inertia; 2D PCA projection (~78.1% variance explained) and interactive assignment in Streamlit |
| **Revenue & profit forecasting** | `models/Ecommernce.ipynb` | Chronological 80/20 split; `LinearRegression` and `RandomForestRegressor` for monthly revenue and monthly profit; 18 lag/rolling/quarter features and an 8-month backtest |
| **Churn prediction** | `models/Customer churn.ipynb` | Saved `LogisticRegression` pipeline with 8 exact features and the preserved `0.491` decision threshold, reused by the Streamlit ML Lab |

<sub>MLflow experiments: `TheLook_Churn_Prediction`, `TheLook_Customer_Segmentation`, and `Monthly_Revenue_Forecasting`. Profit models were exported once with `scripts/export_profit_models.py` so the Streamlit app performs pure inference with no runtime retraining.</sub>

### Data quality results

- **7/7 primary keys** are null-free and duplicate-free in the cleaned snapshot.
- **9/9 declared foreign-key relationships** have zero orphans.
- **6/7 schemas** match exactly; `inventory_items` adds the derived `available` flag.
- Missing values are concentrated in lifecycle timestamps and guest events, and are documented rather than silently imputed.
- The notebook extraction cross-check and leakage guard pass before modeling.

### Scope and caveats

These are descriptive results from a fixed snapshot, not causal claims. There is no live production ingestion: the scheduled Kafka branch is a bounded batch, and the continuous simulator replays historical events. There is no SLA, no production scheduler for Gold/dbt/BI, and no model monitoring. The ML result should be treated as a benchmark, not a deployed decision system.

---

<a id="learning-outcomes"></a>
## 🎯 Learning Outcomes

| Engineering discipline | Concrete practice demonstrated in this repository |
|:--|:--|
| **Medallion Data Engineering** | Separating raw `bronze`, typed/deduplicated `silver`, and dimensional `gold` contracts with Parquet (`cleaned_data/*.parquet`) as a replayable hand-off |
| **Incremental ETL & Idempotency** | High-water-mark filtering (`MAX(pk)`), primary-key deduplication (`keep="last"`), and 10,000-row transactional batch inserts in `src/depi_project/etl/silver/load_script.py` |
| **Dimensional Modeling** | Designing a three-fact, six-conformed-dimension galaxy schema with surrogate keys, degenerate dimensions, unknown members (`-1`), `YYYYMMDD` integer date keys, and a stream aggregate in `sql/gold/galaxy_schema_etl.sql` |
| **Analytics Engineering** | Publishing ten business-facing SQL views and `ref()` lineage in `depi_dbt/depi_analytics_new/`, while explicitly documenting revenue-status semantics against BI |
| **Workflow Orchestration** | Orchestrating parallel Papermill notebook runs, a fail-fast Parquet gate, Silver loading, and Kafka tasks with `LocalExecutor` in `airflow/dags/depi_etl_dag.py` |
| **Event Streaming** | Implementing a Kafka 3.9.0 KRaft producer/consumer pair (`src/depi_project/streaming/`) with a `stream.state` cursor/offset guard, hourly aggregation, and offset commits ordered after PostgreSQL writes, plus a continuous simulator with advisory-lock single-instance safety and deadlock retries |
| **Leakage-Safe ML Benchmarking** | Enforcing a strict `2021-06-08` temporal feature cutoff, independent SQL feature cross-checks, 5-fold CV, and out-of-fold threshold tuning in `notebooks/customer_churn_prediction.ipynb` |
| **ML Engineering & Tracking** | Building churn, RFM/KMeans segmentation, and revenue/profit forecasting models from Gold data, tracking experiments in MLflow (`models/mlflow.db`), reusing persisted artifacts for inference, and running batch predictions (`src/depi_project/ml/runner.py`) |
| **Analytics App Development** | Delivering a Streamlit + Plotly platform (`streamlit_app/`) over the Gold schema with SQL-backed exploration, BI filters, ML inference, pipeline monitoring, inventory analytics, real-time activity, and data-quality checks |
| **Desktop & DevOps Tooling** | Building a GTK4/libadwaita DataForge control center (`desktop/`) and shell launchers (`scripts/dataforge-*.sh`) that manage the Compose stack and dashboard |
| **Automated Testing, Docker & CI/CD** | Writing 109 unit/integration/service tests (`tests/`), containerizing Airflow + Kafka (`airflow/docker-compose.yaml`), and gating pushes via `.github/workflows/ci.yml` |

---

<a id="streamlit-platform"></a>
## 🖥️ DataForge — Streamlit Analytics & ML Platform

The repository includes a production-grade dark analytics and machine learning web application built with **Streamlit** and **Plotly** directly on top of the PostgreSQL `gold` schema and pre-trained ML pipelines. `streamlit_app/app.py` registers six pages by default; four additional page modules are included in `streamlit_app/pages/`.

### Features

- **01 · Command Center**: Executive KPIs (Revenue, Profit, Orders, AOV, Customers, Products, Units Sold), monthly trends, lifecycle mix, category leaders, and query-verified observations.
- **02 · Data Explorer**: Server-side SQL discovery, search, column filtering, sorting, and pagination across all 20 `gold` tables and dbt views.
- **03 · Business Intelligence**: Multi-dimensional analytics studio (Revenue, Product/Brand, Customer/Geo, Orders/Inventory) driven by live date, department, category, brand, and status filters.
- **04 · Machine Learning Lab**:
  - **Customer Churn Intelligence**: Saved `LogisticRegression` pipeline (`SimpleImputer` + `StandardScaler`), 8 exact features, preserved `0.491` decision threshold, and real Gold customer preset loader.
  - **Revenue & Profit Forecasting**: All 4 pre-trained models (`LinearRegression` & `RandomForestRegressor` for `Monthly_Revenue` and `Monthly_Profit`), 18 exact features with auto-calculated 3-month rolling means and quarters, and 8-month backtest comparison.
  - **Customer Segmentation Studio**: Saved `KMeans` (`k=4`) RFM pipeline (`log1p` + `StandardScaler`), 2D PCA projection (`78.1%` variance explained), cluster profiles, and interactive new-customer assignment.
- **05 · Pipeline Architecture**: Interactive Medallion + Kafka streaming + dbt + ML data lineage diagram and layer footprint.
- **06 · Pipeline Monitoring**: PostgreSQL health & latency, schema row counts, data freshness timestamps, Kafka `stream.state` cursors, dbt `run_results.json`, Parquet staging inventory, and Airflow REST API probe with historical local log fallback.
- **07 · Inventory Intelligence** *(included module)*: Stock health, distribution, sell-through, and valuation analytics over `gold.fact_inventory`.
- **08 · Real-Time Activity** *(included module)*: Continuous Kafka simulator control (Start / Pause / Resume / Stop) plus live heartbeats, lifecycle counts, and checkpoints.
- **09 · Data Quality Monitor** *(included module)*: Read-only Silver/Gold key and schema checks backed by `monitoring_service.py`.
- **12 · ML Model Performance** *(included module)*: Saved evaluation metrics and latest batch prediction activity from `monitoring_service.py`.

> The four modules above exist on disk but are not wired into the default `st.navigation` in `streamlit_app/app.py`; register them there to expose them in the sidebar.

### Launch Instructions

```bash
# Ensure PostgreSQL is running and .env is configured
uv run streamlit run streamlit_app/app.py
```

Open in your browser: `http://localhost:8501`

> Note on unpersisted profit models: `lr_profit` and `rf_profit` from `models/Ecommernce.ipynb` were originally in notebook memory only; they are exported once to `models/exported/` via `uv run python scripts/export_profit_models.py` so the Streamlit app performs pure inference with zero runtime retraining.

---

<a id="future-improvements"></a>
## 🛣️ Future Improvements

| Priority | Improvement | Why it matters |
|:--|:--|:--|
| **High** | Extend the Airflow DAG to validation, Gold, dbt, and a BI refresh | The orchestration boundary is currently the biggest operational gap |
| **High** | Add dbt exposures, snapshots, and source-freshness checks | Extend the existing `sources.yml` + schema tests into full lineage and freshness monitoring |
| **High** | Extend CI with SQL linting and a dbt build against an ephemeral PostgreSQL instance | CI currently parses dbt but does not execute the models or run `dbt test` |
| **High** | Wire the continuous simulator into `airflow/docker-compose.yaml` and the default Streamlit navigation | The simulator modules and page exist but are not launched by the base stack |
| **Medium** | Register pages 07/08/09/12 in `streamlit_app/app.py` | Four page modules are included but not visible in the sidebar |
| **Medium** | Add a dedicated `kafka-simulator` / `kafka-consumer` Compose service and declare `kafka-python-ng` in `pyproject.toml` | Close the simulator deployment and dependency gap |
| **Medium** | Add producer/consumer tests for the scheduled bridge | The simulator has tests, but the scheduled producer/consumer do not |
| **Medium** | Replace the full Gold rebuild with merge/upsert facts | Reduce runtime and enable incremental refreshes |
| **Medium** | Replace the text-based `MAX(pk)` watermark in the Silver loader with a numeric sequence or ingestion timestamp | Make Silver loads safe for non-monotonic or UUID keys |
| **Medium** | Convert cleaning notebooks to parameterized scripts | Make the pipeline fully headless and testable end to end |
| **Medium** | Add an integration test against a disposable PostgreSQL instance | Cover the loader and Gold SQL, not just mocked units |
| **Medium** | Parameterize the Power BI Parquet path and commit a `.pbix` + screenshot | Improve reproducibility and portfolio presentation |
| **Medium** | Add monitoring, drift detection, and retraining for the persisted ML models | Turn the MLflow-tracked artifacts into an operable ML system |
| **Low** | Add data-quality gates that fail the pipeline | The validation notebook currently reports but does not block |
| **Low** | Add partitioned Parquet and incremental transformations | Prepare for larger data volumes |
| **Low** | Define a Bronze ingestion contract | Make the source boundary explicit and testable |

---

<a id="contributors"></a>
## 👥 Contributors

The project was delivered by a six-person team. Roles follow the data lifecycle: cleaning and quality, warehousing, orchestration, DevOps/streaming, machine learning, and business intelligence. The same table appears in `docs/FULL_PROJECT_WALKTHROUGH.md`.

| # | Team member | Role | Primary ownership in this repository |
|--:|:--|:--|:--|
| 1 | **Ziad Khaled** | **Team Leader — Data Cleaning & Quality Checking** | Overall delivery, cleaning notebooks (`notebooks/*.ipynb`), reusable validation library (`src/depi_project/cleaning/check.py`), validation notebook and CSV reports (`validation/`), pytest quality suite |
| 2 | **Ahmed Ayman** | **Data Warehousing & Schema** | Bronze → Silver contracts, `sql/silver/create/schema.sql`, the Gold galaxy schema (`sql/gold/galaxy_schema_etl.sql`), dimensions, facts, surrogate keys, unknown members |
| 3 | **Malak Ashraf** | **Orchestration (Apache Airflow)** | Airflow DAG (`airflow/dags/depi_etl_dag.py`), Papermill notebook execution, Parquet quality gate, Dockerized Airflow stack |
| 4 | **Amr Mostafa** | **DevOps & Deployment — Kafka — Streamlit** | Docker/Compose, CI/CD (`.github/workflows/ci.yml`), Kafka producer/consumer/rebuild (`src/depi_project/streaming/`), the Streamlit analytics & ML platform (`streamlit_app/`) |
| 5 | **Omar Hassan** | **Machine Learning Models & MLflow** | Churn, segmentation, and revenue/profit forecasting notebooks (`models/*.ipynb`, `notebooks/customer_churn_prediction.ipynb`), MLflow tracking, model artifacts, evaluation reports |
| 6 | **Mennatullah Hesham** | **Power BI Dashboards** | Three-page Power BI report (`powerbi/customer_churn_depi.pbit`), 19 DAX measures, report documentation (`powerbi/Customer_Churn_PowerBI_Documentation.docx`) |

Built as part of the **Digital Egypt Pioneers Initiative (DEPI)** — Data Engineering Track.

### Contributing

1. Fork the repository.
2. Create a branch: `git checkout -b feature/my-improvement`.
3. Make a focused change and run `uv run pytest tests/ -v`.
4. Open a pull request with the problem, the change, and the verification steps.

> No license file is currently included in this repository. Contact the maintainer before redistributing or reusing the code outside this project.

---

<div align="center">

**If this project is useful as a reference, a star is appreciated.**

<sub>Python · PostgreSQL · Parquet · Airflow · Kafka · dbt · Power BI · scikit-learn</sub>

</div>
