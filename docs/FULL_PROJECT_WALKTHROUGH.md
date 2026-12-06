# DEPI E-Commerce Data Warehouse — Full Project Walkthrough

**A complete, end-to-end documentation of the DEPI data platform: from Kaggle CSVs to PostgreSQL, through cleaning, quality checks, the Bronze/Silver/Gold medallion layers, Airflow, Kafka, dbt, Power BI, machine learning with MLflow, and the Streamlit application.**

> **Document scope.** This walkthrough is written from the repository itself: the `README.md`, `docs/PROJECT_GUIDE.md`, `docs/data-cleaning-and-silver-layer.md`, the dbt project, the Power BI documentation, the notebooks, the SQL, the Airflow DAG, the streaming modules, the tests, and the validation reports. It describes what the project actually implements and clearly flags anything that is an assumed or historical step (such as the original Kaggle upload to Bronze, which happened before the repository boundary).

---

## Team & Responsibilities

The project was delivered by a six-person team. The order below follows the data lifecycle: the team lead owns cleaning and quality, then warehousing, orchestration, DevOps/streaming, machine learning, and finally business intelligence.

| # | Team member | Role | Primary ownership in this repository |
|--:|:--|:--|:--|
| 1 | **Ziad Khaled** | **Team Leader · Data Cleaning & Quality Checking** | Overall delivery, cleaning notebooks (`notebooks/*.ipynb`), reusable validation library (`src/depi_project/cleaning/check.py`), validation notebook and CSV reports (`validation/`), pytest quality suite |
| 2 | **Ahmed Ayman** | **Data Warehousing & Schema** | Bronze → Silver contracts, `sql/silver/create/schema.sql`, the Gold galaxy schema (`sql/gold/galaxy_schema_etl.sql`), dimensions, facts, surrogate keys, unknown members |
| 3 | **Malak Ashraf** | **Orchestration (Apache Airflow)** | Airflow DAG (`airflow/dags/depi_etl_dag.py`), Papermill notebook execution, Parquet quality gate, Dockerized Airflow stack |
| 4 | **Amr Mostafa** | **DevOps & Deployment · Kafka · Streamlit** | Docker/Compose, CI/CD (`.github/workflows/ci.yml`), Kafka producer/consumer/rebuild (`src/depi_project/streaming/`), the Streamlit analytics & ML platform (`streamlit_app/`) |
| 5 | **Omar Hassan** | **Machine Learning Models & MLflow** | Churn, segmentation, and revenue/profit forecasting notebooks (`models/*.ipynb`, `notebooks/customer_churn_prediction.ipynb`), MLflow tracking, model artifacts, evaluation reports |
| 6 | **Mennatullah Hesham** | **Power BI Dashboards** | Three-page Power BI report (`powerbi/customer_churn_depi.pbit`), 19 DAX measures, report documentation (`powerbi/Customer_Churn_PowerBI_Documentation.docx`) |

---

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [Business Problem and Design Goals](#2-business-problem-and-design-goals)
3. [Architecture at a Glance](#3-architecture-at-a-glance)
4. [Phase 1 — Kaggle to PostgreSQL Bronze](#4-phase-1--kaggle-to-postgresql-bronze)
5. [Repository Map](#5-repository-map)
6. [Phase 2 — Cleaning Notebooks (Bronze to Parquet)](#6-phase-2--cleaning-notebooks-bronze-to-parquet)
7. [Phase 3 — The Data Quality Program](#7-phase-3--the-data-quality-program)
8. [Phase 4 — The Silver Layer](#8-phase-4--the-silver-layer)
9. [Phase 5 — The Gold Galaxy Schema](#9-phase-5--the-gold-galaxy-schema)
10. [Phase 6 — Airflow Orchestration](#10-phase-6--airflow-orchestration)
11. [Phase 7 — Kafka Event Streaming](#11-phase-7--kafka-event-streaming)
12. [Phase 8 — dbt Analytics Models](#12-phase-8--dbt-analytics-models)
13. [Phase 9 — Power BI Reporting](#13-phase-9--power-bi-reporting)
14. [Phase 10 — Machine Learning and MLflow](#14-phase-10--machine-learning-and-mlflow)
15. [Phase 11 — The Streamlit Analytics & ML Platform](#15-phase-11--the-streamlit-analytics--ml-platform)
16. [End-to-End Runbook](#16-end-to-end-runbook)
17. [Results and Insights](#17-results-and-insights)
18. [Known Limitations and Caveats](#18-known-limitations-and-caveats)
19. [Future Roadmap](#19-future-roadmap)
20. [Glossary](#20-glossary)
- [Appendix A — Environment Variables](#appendix-a--environment-variables)
- [Appendix B — Expected Checkpoints](#appendix-b--expected-checkpoints)
- [Appendix C — Documentation Index](#appendix-c--documentation-index)

---

## 1. Executive Summary

This project is an **end-to-end e-commerce analytics warehouse** built for the **Digital Egypt Pioneers Initiative (DEPI)**, Data Engineering track. It takes the **TheLook e-commerce dataset**, loads it into a PostgreSQL **Bronze** schema, cleans and validates it in **Jupyter notebooks**, hands it off as **Parquet**, loads it incrementally into **Silver**, and models it into a **Gold galaxy schema**. On top of Gold the project publishes **ten dbt views**, a **three-page Power BI report**, a **leakage-safe churn benchmark**, a **customer segmentation** study, **revenue/profit forecasting**, and a **six-page Streamlit platform**.

At a glance:

| Dimension | Verified implementation |
|:--|:--|
| **Source** | 7 TheLook operational tables (Kaggle) loaded into PostgreSQL `bronze` |
| **Scale** | **3,343,644** cleaned rows across 7 Parquet files (~187 MB) |
| **Medallion layers** | Bronze (raw) → Silver (typed, deduplicated) → Gold (galaxy model) |
| **Gold model** | **3 facts + 6 conformed dimensions + 1 analytics view + 1 stream aggregate** |
| **Analytics** | **10 dbt models**, all materialized as views |
| **Orchestration** | Airflow DAG `depi_notebooks_to_silver`, **11 tasks**, daily at 02:00 Africa/Cairo |
| **Streaming** | Kafka 3.9.0 topic `thelook.events`, producer → topic → hourly Gold aggregate |
| **BI** | **3 Power BI pages, 28 visuals, 19 DAX measures** |
| **ML** | Churn benchmark (4 models), KMeans segmentation (k=4), revenue/profit forecasting (LR + RF) |
| **Quality** | Schema/PK/FK/null reports, **81 automated test functions**, CI with pytest + dbt parse + DAG import check |
| **Serving** | Power BI template, Streamlit app, MLflow-tracked models |
| **Stack** | Python 3.13 · PostgreSQL · Parquet · Airflow · Kafka · dbt · Power BI · scikit-learn · XGBoost · MLflow |

The core design principle is **traceability**: every number should be traceable to a defined layer, a known grain, and a repeatable command.

---

## 2. Business Problem and Design Goals

An e-commerce company stores data in separate operational tables: customers, orders, line items, products, inventory units, distribution centers, and website events. Each table has a different grain, different null semantics, and different quirks. A simple executive question — *"Which categories drive profitable revenue, and which customers are disappearing?"* — requires joining half a dozen tables and making consistent decisions about order status, returns, and dates.

Without a warehouse, every analyst rebuilds the joins, applies different filters, and reports different numbers. This project solves that by creating a **single modeled warehouse** where:

- Revenue, cost, and profit have one definition in `gold.fact_sales`.
- Customers, products, dates, locations, and event contexts are **conformed dimensions**.
- Inventory and clickstream stay at their true grain instead of being forced into a sales table.
- Analysts query named business concepts such as `vw_monthly_sales` and `vw_customer_segments`.
- Churn features are built from the same trusted model, with a strict time cutoff to prevent leakage.

### Design goals

1. Turn normalized operational tables into a trustworthy analytical model.
2. Make cleaning and loading **repeatable, inspectable, and testable**.
3. Preserve the meaning of nulls instead of hiding it with blanket imputation.
4. Model sales, inventory, and clickstream as **separate fact processes sharing dimensions**.
5. Expose business concepts through **dbt views**, not ad-hoc joins.
6. Exercise a bounded **event-stream path** with explicit batching and idempotency semantics.
7. Produce a BI layer and an ML baseline that are honest about their limitations.

---

## 3. Architecture at a Glance

### 3.1 The medallion pipeline

```text
                       ┌─────────────────────────────────────────────┐
   Kaggle CSVs         │              PostgreSQL                     │
  (TheLook)  ────────► │  bronze  ──►  cleaning  ──►  silver  ──► gold │ ──► dbt / BI / ML / Streamlit
                       │  (raw)       (notebooks)    (typed)   (model) │
                       └─────────────────────────────────────────────┘
                                              │
                                       cleaned_data/*.parquet
                                        (replayable hand-off)
```

| Layer | Storage | Objects | Scale | Guarantee | Implemented by |
|:--|:--|:--|:--|:--|:--|
| 🥉 **Bronze** | PostgreSQL `bronze` | 7 source tables | 3,343,644 rows | Raw, untouched operational data | External prerequisite (Kaggle upload) |
| 🥈 **Silver** | PostgreSQL `silver` | 7 loaded tables | 3,343,644 rows | Typed, deduplicated, analysis-safe; `events` feeds Kafka | `src/depi_project/etl/silver/load_script.py` |
| 🥇 **Gold** | PostgreSQL `gold` | 3 facts + 6 dims + 1 view + 1 stream aggregate | 3,089,591 fact rows | Conformed surrogate keys, query-ready model | `sql/gold/galaxy_schema_etl.sql` |
| 📊 **Serving** | Views + BI/ML apps | 10 dbt views, 3 BI pages, 4 ML models, Streamlit | — | Business concepts, not raw joins | dbt, Power BI, scikit-learn, Streamlit |

### 3.2 System components

| Component | Responsibility | Key artifact |
|:--|:--|:--|
| **Bronze** | System of record for raw operational tables | PostgreSQL `bronze` schema |
| **Cleaning notebooks** | Profile, cast, normalize, and export each table | `notebooks/*.ipynb`, `cleaned_data/*.parquet` |
| **Validation** | Audit schema, keys, relationships, and nulls | `validation/01_schema_validation.ipynb`, `validation/reports/*.csv` |
| **Silver loader** | Incrementally append new rows with deduplication | `src/depi_project/etl/silver/load_script.py` |
| **Kafka stream** | Move a bounded batch of new events through a topic and aggregate them hourly | `src/depi_project/streaming/` |
| **Gold SQL** | Build dimensions, facts, the activity view, and the stream aggregate | `sql/gold/galaxy_schema_etl.sql` |
| **dbt project** | Publish ten business-facing views | `depi_dbt/depi_analytics_new/models/*.sql` |
| **Power BI** | Three-page analytical report | `powerbi/customer_churn_depi.pbit` |
| **ML** | Churn, segmentation, forecasting + MLflow tracking | `models/*.ipynb`, `notebooks/customer_churn_prediction.ipynb` |
| **Airflow** | Orchestrate notebook → Parquet → Silver → Kafka | `airflow/dags/depi_etl_dag.py` |
| **Streamlit** | Analytics & ML web application over Gold | `streamlit_app/app.py` |

### 3.3 The galaxy schema

A **star schema** has one fact surrounded by dimensions. A **galaxy schema** has multiple fact tables sharing the same conformed dimensions. This project has three fact processes — sales, inventory, and website events — that share six dimensions.

```mermaid
flowchart TD
    DD[📅 dim_date]
    DU[👤 dim_user]
    DP[📦 dim_product]
    DL[📍 dim_location]
    DC[🏭 dim_distribution_center]
    DEP[🧭 dim_event_profile]

    FS[💰 fact_sales]
    FI[🏬 fact_inventory]
    FE[🖱️ fact_events]
    FSE[⏱️ fact_stream_events_hourly]

    DD --- FS
    DU --- FS
    DP --- FS

    DP --- FI
    DC --- FI
    DD --- FI

    DU --- FE
    DP --- FE
    DL --- FE
    DEP --- FE
    DD --- FE

    DD --- FSE
    DEP --- FSE
```

Existing diagrams in the repository:

- `docs/images/architecture.svg` — system architecture
- `docs/images/medallion.svg` — Bronze/Silver/Gold layers
- `docs/images/galaxy_schema.svg` and `sql/gold/galaxy_schema.svg` — the dimensional model
- `docs/images/data_quality.svg` — quality scorecard
- `docs/images/airflow_dag.svg` — orchestration graph
- `docs/images/dbt_lineage.svg` — dbt lineage
- `docs/images/powerbi_report_map.svg` — Power BI report map

---

## 4. Phase 1 — Kaggle to PostgreSQL Bronze

> **Repository boundary.** The committed repository starts at Bronze. It does not contain the raw Kaggle files or a Bronze ingestion script. This section documents the ingestion step the team performed **before** the repository's code boundary, so that the full journey is reproducible end to end.

### 4.1 The dataset

The source is the **TheLook e-commerce dataset**, a public Google Analytics-style e-commerce dataset distributed on Kaggle. It contains seven operational tables covering customers, orders, line items, products, inventory, distribution centers, and website clickstream events.

The cleaned snapshot covers orders from **12 January 2019 to 8 June 2022**.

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

What the data contains:

- **Customers** with age, gender, city/state/country, postal code, and acquisition source.
- **Orders** with status (`Shipped`, `Complete`, `Processing`, `Cancelled`, `Returned`) and created/shipped/delivered/returned timestamps.
- **Line items** with sale price and links to product and inventory unit.
- **Products** with brand, category, department, cost, retail price, and distribution center.
- **Inventory units** with acquisition cost and sold timestamp.
- **Website events** with event type, browser, traffic source, URI, session, sequence number, and optional user ID.

### 4.2 Step-by-step: Kaggle → PostgreSQL

The team followed this sequence:

1. **Download the dataset** from Kaggle (TheLook e-commerce) as CSV files.
2. **Create the database and the Bronze schema** in PostgreSQL.
3. **Read each CSV with pandas** and write it to `bronze.<table>` through the same SQLAlchemy engine the rest of the project uses.
4. **Stamp ingestion metadata** so each row can be traced to its load (`_ingested_at`, later dropped during cleaning).
5. **Verify row counts** against the source to confirm a complete load.

A representative ingestion script consistent with the project's connection module:

```python
from pathlib import Path

import pandas as pd
from sqlalchemy import text

from depi_project.dbconnection.connection import get_engine

# 1. Point at the downloaded Kaggle CSVs
RAW_DIR = Path("data/raw")

TABLES = [
    "users",
    "orders",
    "order_items",
    "products",
    "inventory_items",
    "distribution_centers",
    "events",
]

engine = get_engine()

# 2. Ensure the Bronze schema exists
with engine.begin() as conn:
    conn.execute(text("CREATE SCHEMA IF NOT EXISTS bronze"))

# 3. Load every CSV into Bronze
for name in TABLES:
    df = pd.read_csv(RAW_DIR / f"{name}.csv")
    df.to_sql(
        name,
        engine,
        schema="bronze",
        if_exists="replace",
        index=False,
        chunksize=50_000,
    )
    print(f"bronze.{name}: {len(df):,} rows")
```

The database is configured entirely through environment variables (see [Appendix A](#appendix-a--environment-variables)):

```env
DB_HOST=localhost
DB_PORT=5432
DB_NAME=depi_db
DB_USER=your_username
DB_PASSWORD=your_password
```

### 4.3 Why Bronze is a separate layer

Bronze is intentionally **immutable** in this repository. Nothing writes back to it, and no business logic reaches into it after cleaning. This gives the team a faithful copy of the source that can be re-read at any time if a cleaning decision needs to be revisited. The only artifact carried from Bronze into cleaning is the raw table itself.

### 4.4 How the notebooks access Bronze

The notebooks never open CSV files. They read Bronze through a tiny reusable loader, `src/depi_project/etl/bronze/loader.py`:

```python
def load_table(schema: str, table: str) -> pd.DataFrame:
    engine = get_engine()
    query = text(f'SELECT * FROM "{schema}"."{table}"')
    with engine.connect() as connection:
        df = pd.read_sql(query, connection)
    return df
```

Every cleaning notebook starts with:

```python
from depi_project.etl.bronze.loader import load_table
from depi_project.cleaning.check import *
import pandas as pd

df = load_table("bronze", "<table>")
```

The connection itself is built once and cached by `src/depi_project/dbconnection/connection.py`:

```python
@lru_cache(maxsize=1)
def get_engine():
    url = URL.create(
        drivername="postgresql+psycopg2",
        username=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", 5432)),
        database=os.getenv("DB_NAME"),
    )
    return create_engine(url, pool_pre_ping=True)
```

---

## 5. Repository Map

```text
depi-project/
│
├── airflow/                         # Orchestration stack
│   ├── dags/depi_etl_dag.py         # 7 notebooks -> check -> Silver -> Kafka
│   ├── docker-compose.yaml          # Airflow 2.10.5 + Kafka 3.9.0
│   ├── Dockerfile                   # Pinned notebook + Kafka client deps
│   └── config/, plugins/, logs/
│
├── depi_dbt/depi_analytics_new/     # dbt project
│   ├── dbt_project.yml              # name, profile, view materialization
│   └── models/*.sql                 # 10 analytics views
│
├── docs/                            # Documentation and diagrams
│   ├── PROJECT_GUIDE.md
│   ├── data-cleaning-and-silver-layer.md
│   ├── FULL_PROJECT_WALKTHROUGH.md  # this document
│   ├── dbt-profiles.example.yml
│   ├── airflow-compose.override.example.yml
│   └── images/                      # SVG diagrams
│
├── notebooks/                       # Cleaning + churn notebooks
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
├── models/                          # ML notebooks, MLflow DB, artifacts
│   ├── Ecommernce.ipynb             # revenue/profit forecasting
│   ├── Customer churn.ipynb         # churn + interactive prediction
│   ├── Customer_Segmentation.ipynb  # RFM + KMeans
│   ├── mlflow.db                    # MLflow SQLite tracking store
│   ├── mlruns/                      # logged runs and model artifacts
│   └── exported/                    # profit models exported for Streamlit
│
├── powerbi/
│   ├── customer_churn_depi.pbit     # 3-page report template
│   └── Customer_Churn_PowerBI_Documentation.docx
│
├── reports/                         # Committed EDA / ML figures (PNG)
│
├── sql/
│   ├── silver/create/schema.sql     # Reference DDL (9 tables; 7 loaded)
│   └── gold/
│       ├── galaxy_schema_etl.sql    # Dimensions, facts, view, checks
│       └── galaxy_schema.svg
│
├── src/depi_project/
│   ├── cleaning/check.py            # Validation helpers
│   ├── dbconnection/connection.py   # Cached SQLAlchemy engine
│   ├── etl/
│   │   ├── bronze/loader.py         # Schema-qualified reader
│   │   ├── silver/load_script.py    # Incremental Parquet -> Silver
│   │   └── gold/loader.py           # Gold -> ML datasets
│   └── streaming/
│       ├── common.py                # Topic, bootstrap, batch size, state DDL
│       ├── producer.py              # silver.events -> thelook.events
│       ├── consumer.py              # thelook.events -> gold.fact_stream_events_hourly
│       └── rebuild_consumer.py      # Replay topic into the aggregate
│
├── streamlit_app/                   # 6-page analytics & ML web app
│   ├── app.py
│   ├── pages/                       # 01..06 pages
│   ├── components/                  # charts, layout, metrics, tables, sidebar
│   ├── services/                    # data, database, churn, forecasting, segmentation, airflow
│   ├── styles/theme.css
│   └── utils/                       # formatting, validation
│
├── tests/                           # 81 test functions
├── validation/
│   ├── 01_schema_validation.ipynb
│   └── reports/                     # 4 committed CSV audit reports
│
├── scripts/export_profit_models.py  # One-time profit model exporter
├── cleaned_data/                    # Generated Parquet (gitignored)
├── .github/workflows/ci.yml         # pytest + dbt parse + DAG import check
├── .env.example
├── pyproject.toml
├── uv.lock
└── README.md
```

---

## 6. Phase 2 — Cleaning Notebooks (Bronze to Parquet)

Each source table has a dedicated Jupyter notebook. The notebooks are intentionally narrative: they profile the data, show cleaning decisions, and export a stable Parquet contract. This Parquet hand-off is what makes the pipeline **replayable**: the Silver loader can be run repeatedly against the same snapshot.

### 6.1 The standard notebook workflow

Every cleaning notebook follows the same pattern:

1. Load the raw table from Bronze with `load_table("bronze", "<table>")`.
2. Run validation helpers and inspect the data.
3. Cast identifier columns to string.
4. Drop ingestion/operational columns.
5. Apply table-specific transformations.
6. Export to `cleaned_data/<table>.parquet` with `index=False`.

### 6.2 Per-notebook transformations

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

### 6.3 Details that matter

**`distribution_centers`** — The smallest table. IDs become strings, coordinates and ingestion metadata are dropped. Result: `id`, `name` (10 rows).

**`events`** — `id` is cast to string. `user_id` is cast to `Int64` and then to string, preserving nulls. A `user_type` column is derived:

- `"registered"` for every row by default.
- `"guest"` where `user_id` is null.

This produces the ~46% null `user_id` values seen in validation as the guest event population.

**`inventory_items`** — IDs are cast to string; `product_sku` and `_ingested_at` are dropped; `cost` and `product_retail_price` are rounded to two decimals; empty strings are replaced with `"N/A"`. The derived `available` column counts unsold units per product:

```python
df["available"] = (
    df["sold_at"].isna().astype(int)
    .groupby(df["product_id"])
    .transform("sum")
)
```

The notebook also derives a temporary product extract for 26 product IDs and writes `cleaned_data/temp.parquet`. This file is a helper artifact only and is explicitly excluded from the Silver load.

**`orders`** — IDs are cast to string, `_ingested_at` and `gender` are dropped. Timestamp ordering is validated and invalid rows are counted:

- `created_at > shipped_at`
- `shipped_at > delivered_at`
- `delivered_at > returned_at`

Invalid timestamp rows are **logged, not removed**. Nulls in `returned_at`, `delivered_at`, and `shipped_at` are expected and preserved.

**`order_items`** — IDs are cast to string, `_ingested_at` is dropped, and `sale_price` is rounded. The same timestamp-ordering validation runs, then the duplicated date columns are dropped because `orders` owns lifecycle dates.

**`products`** — IDs are cast to string; missing `name` and `brand` are filled with `"Unknown"`; `sku` and `_ingested_at` are dropped; prices are rounded.

**`users`** — `id` is cast to string; `full_name` is built from `first_name` and `last_name`; coordinates, ingestion metadata, and the name parts are dropped.

**`user_info`** — Reads the cleaned `orders` and `users` Parquet files and derives customer recency:

```python
df_order_dates = (
    df_orders.groupby("user_id")
    .agg(first_order_date=("created_at", "min"),
         last_order_date=("created_at", "max"))
    .reset_index()
)

overall_last_order = df_orders["created_at"].max()
df_order_dates["days_since_last_order"] = (
    overall_last_order - df_order_dates["last_order_date"]
).dt.days
```

The result is `cleaned_data/customer_activity.parquet` (79,894 rows), used by the Power BI churn page. It is **not loaded by the Silver loader**; the Gold layer replaces it with `gold.vw_customer_activity`.

### 6.4 Cross-cutting cleaning rules

- **Types before semantics.** IDs become strings; prices are rounded; date columns stay timestamps so Gold can build date keys.
- **Nulls are not blanket-filled.** Guest events, unreturned orders, and unsold inventory remain null and are interpreted in context.
- **Duplicates are profiled, then removed at load.** The notebooks report duplicates; the Silver loader drops duplicate primary keys with `keep="last"`.
- **Date-order checks are diagnostics.** They count violations but do not rewrite dates. The output is evidence, not silent correction.
- **Auxiliary output is not loaded.** `temp.parquet` and `customer_activity.parquet` are intentionally excluded from the Silver table map.

---

## 7. Phase 3 — The Data Quality Program

Quality in this project is enforced in **four places**: inside the notebooks, in a dedicated validation notebook that writes audit reports, in the automated test suite, and in CI.

### 7.1 Reusable cleaning and validation toolkit

`src/depi_project/cleaning/check.py` provides small, composable checks reused by every notebook:

| Function | Purpose |
|:--|:--|
| `check_dataframe(data)` | Type guard: input must be a DataFrame |
| `numerical_data(data)` | Select numeric columns |
| `categorical_data(data)` | Select object/category/bool/string columns |
| `get_information(data)` | Print shape, `info()`, and `describe()` |
| `check_missing_values(data)` | Print null counts and percentages |
| `check_duplicates(data)` | Print duplicate rows |
| `check_data_type(data)` | Print dtypes |
| `numeric_validity_checks(data, positive_columns)` | Check positivity constraints |
| `categorical_validity_checks(data)` | Detect empty/whitespace strings |
| `validate_dataframe(data)` | Run the full inspection suite |

These functions raise `TypeError` for non-DataFrames and print structured reports. They are covered by **39 unit tests** in `tests/test_cleaning.py`.

### 7.2 The validation notebook and its reports

`validation/01_schema_validation.ipynb` reads the cleaned Parquet files and writes four CSV reports to `validation/reports/`:

1. **Schema validation** (`schema_report.csv`) — expected columns vs actual columns.
2. **Primary-key integrity** (`primary_key_report.csv`) — nulls and duplicates on each key.
3. **Foreign-key integrity** (`foreign_key_report.csv`) — orphan detection across nine relationships.
4. **Missing values** (`missing_values_report.csv`) — missing counts and percentages per column.

#### Schema contract — 6/7 exact matches

| Table | Total columns | Missing columns | Extra columns | Valid |
|:--|------:|:--|:--|:--:|
| `distribution_centers` | 2 | [] | [] | ✅ |
| `products` | 8 | [] | [] | ✅ |
| `inventory_items` | 12 | [] | `['available']` | ❌ |
| `users` | 12 | [] | [] | ✅ |
| `orders` | 8 | [] | [] | ✅ |
| `order_items` | 7 | [] | [] | ✅ |
| `events` | 14 | [] | [] | ✅ |

`inventory_items` is flagged only because the derived `available` column is not in the expected source schema. That column is intentional and feeds `gold.fact_inventory`.

#### Primary-key integrity — 7/7 valid

| Table | Primary key | Nulls | Duplicates | Valid |
|:--|:--|------:|-----------:|:--:|
| `distribution_centers` | `id` | 0 | 0 | ✅ |
| `products` | `id` | 0 | 0 | ✅ |
| `inventory_items` | `id` | 0 | 0 | ✅ |
| `users` | `id` | 0 | 0 | ✅ |
| `orders` | `order_id` | 0 | 0 | ✅ |
| `order_items` | `id` | 0 | 0 | ✅ |
| `events` | `id` | 0 | 0 | ✅ |

#### Foreign-key integrity — 9/9 valid, zero orphans

| Relationship | Orphans | Valid |
|:--|--------:|:--:|
| `orders.user_id → users.id` | 0 | ✅ |
| `order_items.order_id → orders.order_id` | 0 | ✅ |
| `order_items.user_id → users.id` | 0 | ✅ |
| `order_items.product_id → products.id` | 0 | ✅ |
| `order_items.inventory_item_id → inventory_items.id` | 0 | ✅ |
| `inventory_items.product_id → products.id` | 0 | ✅ |
| `products.distribution_center_id → distribution_centers.id` | 0 | ✅ |
| `inventory_items.product_distribution_center_id → distribution_centers.id` | 0 | ✅ |
| `events.user_id → users.id` | 0 | ✅ |

#### Documented missing values

| Table | Column | Missing | Missing % |
|:--|:--|--------:|----------:|
| `orders` | `returned_at` | 112,353 | 89.94% |
| `orders` | `delivered_at` | 81,325 | 65.10% |
| `inventory_items` | `sold_at` | 306,949 | 62.91% |
| `events` | `user_id` | 1,124,065 | 46.43% |
| `orders` | `shipped_at` | 43,671 | 34.96% |

These nulls are **meaningful**, not defects:

- `orders.*_at` nulls represent orders not yet shipped/delivered/returned.
- `inventory_items.sold_at` null means the unit is still available.
- `events.user_id` null means the event came from a guest (`user_type = "guest"`).

### 7.3 Guards inside the Silver loader

The loader itself adds quality guards:

- Duplicate primary keys are removed before insert.
- Rows are sorted by key before appending.
- Each table loads in its own transaction.
- Re-running the loader is idempotent against the same snapshot.

### 7.4 Automated test suite

The repository defines **81 test functions** across six modules:

| Test module | Focus | Tests |
|:--|:--|------:|
| `test_cleaning.py` | Type guards, selectors, null/duplicate/validity checks | 39 |
| `test_silver_loader.py` | Incremental filtering, dedupe, ordering, schema creation, full load | 14 |
| `test_streamlit_app.py` | Input validation, ML parity, SQL services, page smoke tests | 14 |
| `test_gold_loader.py` | Gold → ML dataset queries and error handling | 7 |
| `test_connection.py` | Engine configuration, defaults, caching, `pool_pre_ping` | 4 |
| `test_bronze_loader.py` | Schema-qualified source reads and empty-table behavior | 3 |
| **Total** | | **81** |

The core unit tests use mocks and temporary Parquet files, so **no live database is required** for the ETL/cleaning tests. Integration-style checks (PostgreSQL health, Streamlit pages) require a configured warehouse.

Run them with:

```bash
uv run pytest tests/ -v
```

### 7.5 Continuous integration

`.github/workflows/ci.yml` runs three independent jobs on push, pull request, and manual dispatch:

| Job | What it verifies |
|:--|:--|
| **Python tests** | `uv sync --locked --dev`, then `uv run pytest tests -v` |
| **dbt parse** | Installs `dbt-postgres`, loads the example profile, and parses the ten models without a database |
| **Airflow DAG check** | Builds the Airflow image, migrates the metadata database, and asserts the DAG loads without import errors |

CI never connects to the warehouse, Power BI, or Kafka, and it does not run the notebooks or the producer/consumer.

### 7.6 ML-specific validation

The churn notebook does more than train models:

- Asserts the extracted schema and one-row-per-customer grain.
- Cross-checks every aggregate against an independent item-grain query.
- Confirms the target matches `gold.vw_customer_activity` for every extracted customer.
- Rejects near-deterministic leakage (`max |corr(feature, target)| < 0.95`).
- Uses IQR detection but caps at the 1st/99th percentiles rather than deleting customers.
- Runs stratified 80/20 holdout plus 5-fold cross-validation.
- Tunes thresholds on out-of-fold training predictions, never on the test set.
- Compares against a majority-class baseline.

---

## 8. Phase 4 — The Silver Layer

Silver is the first **reusable, analysis-safe** dataset. IDs are strings, dates are timestamps, duplicates are removed by primary key, and only new rows are appended.

### 8.1 Silver schema DDL

The reference DDL lives in `sql/silver/create/schema.sql`. Identifier columns are stored as `TEXT`, monetary values as `DOUBLE PRECISION`, and timestamps as `TIMESTAMPTZ`. Example:

```sql
CREATE TABLE orders (
    order_id TEXT,
    user_id TEXT,
    status TEXT,
    created_at TIMESTAMPTZ,
    returned_at TIMESTAMPTZ,
    shipped_at TIMESTAMPTZ,
    delivered_at TIMESTAMPTZ,
    num_of_item BIGINT
);
```

The file also defines `customer_activity`, `distribution_centers`, `events`, `inventory_items`, `order_items`, `products`, `users`, and `customer_reviews`. `customer_reviews` has a primary key, `NOT NULL` constraints, a `rating BETWEEN 1 AND 5` check, and indexes, but no cleaning notebook produces it, so it is not loaded.

> The DDL does not create the schema itself, but the Python loader does: `CREATE SCHEMA IF NOT EXISTS silver`.

### 8.2 Loader configuration

`src/depi_project/etl/silver/load_script.py` defines:

| Constant | Value | Meaning |
|:--|:--|:--|
| `PARQUET_DIR` | `cleaned_data/` | Source directory |
| `SCHEMA` | `silver` | Target schema |
| `CHUNK_SIZE` | `10_000` | Rows per insert batch |
| `TABLES` | table → primary key map | Tables to load and their keys |

The `TABLES` dictionary is the single source of truth for what gets loaded:

```python
TABLES = {
    "distribution_centers": "id",
    "users": "id",
    "products": "id",
    "inventory_items": "id",
    "orders": "order_id",
    "order_items": "id",
    "events": "id",
}
```

### 8.3 Incremental load algorithm

For each `(table, pk)` pair:

1. Look for `cleaned_data/<table>.parquet`. If missing, print a skip message and continue.
2. Read the Parquet file into a DataFrame.
3. Drop duplicate primary keys inside the incoming batch (`keep="last"`).
4. Open a transaction with `engine.begin()`.
5. If `silver.<table>` already exists, read its high-water mark with `SELECT MAX(<pk>)`; otherwise treat it as a first run.
6. Keep only rows where `pk > last_id` (all rows on the first run).
7. If nothing remains, print `no new rows` and skip the insert.
8. Sort by the primary key and append with `to_sql(..., if_exists="append", chunksize=10_000, method="multi")`.
9. Print the number of rows loaded and the watermark.

Each table is loaded in its own transaction, so a failure cannot partially commit that table. The loader does not catch exceptions, so a failure aborts the remaining tables (already loaded tables stay committed).

### 8.4 Tables loaded and skipped

The loader reads exactly the seven tables in `TABLES`. Therefore:

- `temp.parquet` (helper product extract) is ignored.
- `customer_activity.parquet` is ignored; Gold exposes `gold.vw_customer_activity` instead.
- `customer_reviews.parquet` is ignored because no such file is produced.

A missing Parquet file is not an error; it is skipped with a message.

### 8.5 Running the loader

```bash
uv run python -m depi_project.etl.silver.load_script
```

Example first run:

```text
users: loaded 100,000 rows (after id None)
products: loaded 29,120 rows (after id None)
...
```

Re-running with no new rows:

```text
users: no new rows
```

### 8.6 Known Silver caveats

1. **`orders` uses `order_id`, not `id`.** The `TABLES` mapping handles this. Any new table must be added to `TABLES` with the correct key or it is silently ignored.
2. **`customer_activity` is not loaded.** Gold replaces it with a view.
3. **`customer_reviews` has no data source in this repo.**
4. **Text primary keys make `MAX(pk)` lexicographic.** Because IDs are strings, the high-water mark compares strings. This is safe for the static snapshot but is a correctness risk for future incremental runs; a numeric sequence or zero-padded IDs would fix it.
5. **Invalid timestamp orderings are logged, not removed.** Gold uses `COALESCE` to map missing lifecycle dates to the `-1` unknown date key.
6. **Missing values are intentional** and handled downstream rather than imputed.

---

## 9. Phase 5 — The Gold Galaxy Schema

Gold is the only warehouse layer that consumers should query. It owns the dimensional model, conformed keys, and business measures. It is built by `sql/gold/galaxy_schema_etl.sql`.

> ⚠️ **Gold is a full rebuild.** The script begins with `DROP SCHEMA IF EXISTS gold CASCADE`. It is deterministic and reproducible, but it is not an incremental merge. Do not run it against a warehouse you cannot recreate.

### 9.1 Dimension tables — the who, what, where, when

| Dimension | Business meaning | Notable attributes |
|:--|:--|:--|
| `gold.dim_date` | Calendar spine | day, month, quarter, year, weekday; `date_key` = `YYYYMMDD` |
| `gold.dim_user` | Customer profile | age group, gender, acquisition source, location key |
| `gold.dim_product` | Product catalog | brand, category, department, retail price, cost |
| `gold.dim_location` | Geography | city, state, country, postal code |
| `gold.dim_distribution_center` | Fulfillment center | center name |
| `gold.dim_event_profile` | Event context | event type × browser × traffic source |

### 9.2 Fact tables — what happened

| Fact | Grain | Measures | Rows |
|:--|:--|:--|------:|
| `gold.fact_sales` | One order item | `sale_price`, `cost`, `profit` | 180,952 |
| `gold.fact_inventory` | One inventory unit | `cost`, `available`, `is_sold` | 487,901 |
| `gold.fact_events` | One website event | `event_ts`, `sequence_number` | 2,420,738 |
| `gold.fact_stream_events_hourly` | One date × hour × event profile | `event_count` | Varies (Kafka consumer) |

### 9.3 The activity view

`gold.vw_customer_activity` aggregates first/last order dates, recency, and an `is_active` flag per customer at the fixed reference date `2022-06-08`:

```sql
CREATE OR REPLACE VIEW gold.vw_customer_activity AS
SELECT
    du.user_id,
    MIN(dd.full_date) AS first_order_date,
    MAX(dd.full_date) AS last_order_date,
    DATE '2022-06-08' - MAX(dd.full_date) AS days_since_last_order,
    CASE
        WHEN DATE '2022-06-08' - MAX(dd.full_date) < 365 THEN 1
        ELSE 0
    END::INT AS is_active
FROM gold.fact_sales fs
JOIN gold.dim_user du ON du.user_key = fs.user_key
JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
GROUP BY du.user_id;
```

### 9.4 Modeling decisions

- **Galaxy over a single star.** Sales, inventory, and events are different business processes with different grains. They share dimensions without being forced into one fact table.
- **Surrogate keys.** Facts join dimensions on integer keys (`user_key`, `product_key`, `date_key`, `location_key`, `dc_key`, `event_profile_key`), not business IDs.
- **Degenerate dimensions.** `order_id`, `inventory_item_id`, and `session_id` stay on the fact where they belong.
- **Unknown members.** `dim_date`, `dim_location`, `dim_user`, and `dim_product` include deliberate `-1` rows so facts never break on missing references. `dim_distribution_center` and `dim_event_profile` do not; facts use inner joins against them, so unmatched units or events are excluded rather than keyed to a fake member.
- **Derived profit.** `profit = sale_price − COALESCE(inventory_unit_cost, product_cost)`. The actual inventory unit cost is preferred; the product catalog cost is the fallback.
- **Integer date keys.** `dim_date.date_key` is `YYYYMMDD` (for example, `20220608`). It is compact, human-readable, and cheap to join. Unknown or missing lifecycle dates map to `-1`. The calendar is generated from the minimum and maximum dates present across users, orders, inventory, and events, not a hard-coded range.

### 9.5 Expected checkpoints after Gold

| Object | Expected rows |
|:--|------:|
| `silver.events` | 2,420,738 |
| `gold.fact_events` | 2,420,738 |
| `gold.fact_inventory` | 487,901 |
| `gold.fact_sales` | 180,952 |
| `gold.dim_user` | 100,001 (100,000 users + Guest) |
| `gold.dim_product` | 29,121 (29,120 products + Unknown) |
| `gold.vw_customer_activity` | 79,894 |
| `gold.fact_stream_events_hourly` | one row per date / hour / event profile |

The SQL file ends with sanity-check queries comparing these counts to the expected values.

### 9.6 Feeding the ML notebooks

`src/depi_project/etl/gold/loader.py` exposes `load_ml_datasets()`, which returns `(users, orders, order_items, products)` as DataFrames reconstructed from Gold tables and views. It preserves the column names and types expected by the ML notebooks, and it raises clear errors if Gold objects are missing or the database is unreachable.

---

## 10. Phase 6 — Airflow Orchestration

The Airflow DAG orchestrates the notebook → Parquet → Silver path, then the bounded Kafka send/read pair.

### 10.1 DAG configuration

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

### 10.2 Tasks and dependencies

```text
run_users ─┐
run_products ─┤
run_distribution_centers ─┤
run_inventory_items ─┼──> check_parquet_files ──> load_silver
run_orders ─┤                                      │
run_order_items ─┤                                 ▼
run_events ─┘                              send_to_kafka ──> read_from_kafka
```

- Each notebook is executed with **Papermill** against `/opt/airflow/project/notebooks`; executed copies are written to `notebooks/runs/{ds}/`.
- `check_parquet_files` fails if any of the seven expected Parquet files is missing or empty.
- `load_silver` invokes `main()` from the Silver loader.
- `send_to_kafka` and `read_from_kafka` invoke the streaming producer and consumer. The consumer requires `gold.dim_date`, `gold.dim_event_profile`, and the aggregate table, so Gold must be built before triggering the Kafka branch.

### 10.3 What the DAG deliberately does not do

The DAG stops after the Kafka read. It does **not** run `user_info.ipynb`, validation, the Gold SQL rebuild, dbt, Power BI refresh, or ML training. This is deliberate scope, not an implied workflow. Extending it is a roadmap item.

### 10.4 Running Airflow locally

The Docker Compose stack builds an Airflow 2.10.5 image with pinned notebook dependencies and runs a single-node Kafka 3.9.0 broker alongside Airflow. The base compose file sets `DB_HOST=host.docker.internal` and mounts the repository at `/opt/airflow/project`.

```bash
# From the repository root
cp docs/airflow-compose.override.example.yml airflow/docker-compose.override.yaml
cd airflow
docker compose up -d --build
```

Open **http://localhost:8080**. The DAG is paused at creation (`DAGS_ARE_PAUSED_AT_CREATION=true`); unpause it in the UI or trigger it manually after the first run.

The Airflow image pins `numpy==1.26.4`, `pandas==2.1.4`, and `pyarrow==19.0.0` for compatibility with the Airflow 2.10.5 base image, and installs `kafka-python-ng` plus Papermill.

---

## 11. Phase 7 — Kafka Event Streaming

The repository includes a **bounded event-stream branch** built on Apache Kafka. It is deliberately small and inspectable: one producer, one topic, two consumers (live and rebuild), one hourly aggregate table, and one state table for cursors and offsets.

```mermaid
flowchart LR
    S["silver.events<br/>2,420,738 rows"] -->|"producer<br/>next batch by (created_at, id)"| T["Kafka topic<br/>thelook.events"]
    T -->|"consumer group<br/>depi-events-hourly"| D["gold.fact_stream_events_hourly<br/>hourly upsert"]
    T -.->|"rebuild group<br/>depi-events-hourly-rebuild"| D
    ST["stream.state<br/>producer cursor + consumer offset"] -.-> S
```

### 11.1 Stream configuration

| Setting | Default | Where it is defined |
|:--|:--|:--|
| **Topic** | `thelook.events` | `KAFKA_TOPIC` in `streaming/common.py` |
| **Bootstrap (inside Compose)** | `kafka:9092` | `KAFKA_BOOTSTRAP` |
| **Bootstrap (from the host)** | `localhost:9094` | Compose external listener |
| **Producer cursor** | `stream.state` row `producer` | `streaming/producer.py` |
| **Consumer group** | `depi-events-hourly` | `streaming/consumer.py` |
| **Rebuild consumer group** | `depi-events-hourly-rebuild` | `streaming/rebuild_consumer.py` |
| **Batch size** | `STREAM_BATCH_SIZE` (code default `100000`; set lower for small demo batches) | `streaming/common.py` |
| **Source** | `silver.events` | `streaming/common.py` |
| **Target** | `gold.fact_stream_events_hourly` | created by `sql/gold/galaxy_schema_etl.sql` |
| **State** | `stream.state` | created at runtime by `ensure_objects` |

### 11.2 Producer

`src/depi_project/streaming/producer.py`:

1. Reads the `producer` cursor (`last_created_at`, `last_id`) from `stream.state`; it is empty on the first run.
2. Selects the next batch from `silver.events` where `created_at IS NOT NULL`, ordered by `(created_at, id)` and capped by `STREAM_BATCH_SIZE`.
3. Serializes the rows as JSON, keyed by event `id`, and publishes them to `thelook.events` with `acks="all"` and three retries.
4. Flushes the producer, then saves the last `(created_at, id)` as the new cursor. The cursor advances only after Kafka confirms the batch.

On an empty state table the first run starts at the oldest events; it does not jump to the newest.

### 11.3 Consumer

`src/depi_project/streaming/consumer.py`:

1. Subscribes to `thelook.events` with group `depi-events-hourly`, `auto_offset_reset="earliest"`, and `enable_auto_commit=False`.
2. Drains the messages available within the 10-second timeout and keeps only offsets greater than the `consumer` offset stored in `stream.state`.
3. Converts `created_at` to UTC and derives `event_date` and `hour`.
4. Loads `gold.dim_date` and `gold.dim_event_profile` and joins them to the events; an unmatched event raises an error instead of being dropped.
5. Aggregates the batch into `(date_key, hour, event_profile_key)` counts.
6. Upserts the counts into `gold.fact_stream_events_hourly` (adding to any existing `event_count`) and stores the maximum offset in `stream.state` in the **same database transaction**.
7. Commits the Kafka offsets only after that transaction succeeds.

The effective contract is **at-least-once delivery with a state-table guard against double counting**: the aggregate and the stored offset move together, so a retry after a successful database commit but a failed Kafka commit is filtered out by `stream.state` instead of being added twice. The Kafka group offset is not the authority; `stream.state` is.

### 11.4 Rebuild consumer

`src/depi_project/streaming/rebuild_consumer.py` uses the same logic with a separate group (`depi-events-hourly-rebuild`) and a separate state row (`consumer_rebuild`). Because it reads from `earliest` and adds to the aggregate, run it only when you intend to rebuild the aggregate from the topic (for example, after truncating `gold.fact_stream_events_hourly`). Running it alongside the live consumer would double-count events. To replay again, delete the `consumer_rebuild` row from `stream.state` first.

### 11.5 Running the stream locally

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

### 11.6 Scope and limitations

- Only `events` are streamed; orders, products, and inventory are not.
- Each producer run moves at most one batch, selected by `(created_at, id)`.
- The consumer drains whatever the broker has available within the 10-second timeout; it is not batch-limited like the producer.
- The consumer requires the Gold dimensions and aggregate table.
- The topic is auto-created by the broker; partitions and retention are not declared explicitly.
- `gold.fact_stream_events_hourly` is not consumed by dbt, Power BI, or the ML notebook.
- There are no automated tests for the producer or consumer, and `kafka-python-ng` is not declared in `pyproject.toml`.

---

## 12. Phase 8 — dbt Analytics Models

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

### 12.1 Dependency style

Most models reference `gold.*` directly. Only `vw_customer_segments` and `vw_age_group_revenue` use dbt `ref()` dependencies. That is visible in the lineage diagram as dashed versus solid arrows.

### 12.2 Segmentation logic

```sql
CASE
    WHEN ca.is_active = 0 THEN 'Churned'
    WHEN s.orders >= 3    THEN 'Loyal'
    WHEN s.orders = 2     THEN 'Returning'
    ELSE 'New'
END AS segment
```

### 12.3 Important semantic note

The dbt marts aggregate **all** `gold.fact_sales` rows. They do not filter `Cancelled` or `Returned` statuses. Power BI applies its own Revenue measure filter (`NOT order_items[status] IN { "Cancelled", "Returned" }`). If you compare a dbt revenue total to a Power BI card, expect the difference to come from that status policy.

### 12.4 Running dbt

dbt is not pinned in `pyproject.toml`. Install it separately, then point it at the warehouse with the example profile:

```bash
uv tool install dbt-postgres
cp docs/dbt-profiles.example.yml ~/.dbt/profiles.yml
# Edit ~/.dbt/profiles.yml if your host/port differ.

set -a && source .env && set +a
cd depi_dbt/depi_analytics_new
dbt debug
dbt run
dbt docs generate && dbt docs serve
```

`docs/dbt-profiles.example.yml` uses `env_var()` for credentials and sets `schema: gold`, matching the live warehouse.

> The project has no `sources.yml`, dbt tests, snapshots, seeds, or macros. `dbt test` currently has nothing to run. Tests and source freshness are roadmap items.

---

## 13. Phase 9 — Power BI Reporting

The report is shipped as **`powerbi/customer_churn_depi.pbit`**, a Power BI template. The full build documentation and DAX appendix are in **`powerbi/Customer_Churn_PowerBI_Documentation.docx`**.

### 13.1 Report pages

| Page | Visuals | Focus |
|:--|------:|:--|
| **Sales Overview** | 11 | Revenue, orders, AOV, top brands/categories/products/customers, order status |
| **Customer Churn** | 13 | Recency groups, churn by source/age/signup year, new users, delivery, quarterly revenue |
| **Website Funnel** | 4 | Event funnel, traffic sources, monthly visits, conversion rate |

### 13.2 Report data model

- **8 cleaned Parquet tables**: `events`, `distribution_centers`, `inventory_items`, `customer_activity`, `order_items`, `orders`, `products`, `users`.
- **Date table**: 1 January 2019 – 31 December 2022, with year, month, quarter, and year-month columns.
- **Key Measures table**: **19 DAX measures**, including Revenue, Orders, AOV, Profit, Margin %, Churn Rate, Repeat Customer Rate, Never-Ordered %, Sessions, Conversion Rate, and delivery-day measures.
- **Relationships**: `order_items` is the sales fact; `orders`, `users`, `products`, `inventory_items`, and `distribution_centers` form the surrounding model. The `inventory_items → products` relationship is inactive to avoid two paths; `users → Date` (signup date) is also inactive.

### 13.3 Business rules implemented in DAX

- **Revenue** counts items that are `Shipped`, `Complete`, or `Processing`; `Cancelled` and `Returned` are excluded.
- **Churn** means the last order was more than 90 days before the snapshot date (8 June 2022).
- **Snapshot date** is fixed at 8 June 2022 and does not change with the Year slicer.
- **2022 is a partial year**, so year-over-year growth compares the same dates in each year.
- **Privacy**: customers are shown by ID only; names, emails, and addresses are not used in visuals.

Selected DAX:

```dax
Revenue =
CALCULATE (
    SUM ( order_items[sale_price] ),
    NOT order_items[status] IN { "Cancelled", "Returned" }
)

Churn Rate = DIVIDE ( [Churned Customers], [Customers Who Ordered] )

Repeat Customer Rate =
VAR Repeaters =
    COUNTROWS (
        FILTER (
            VALUES ( orders[user_id] ),
            CALCULATE ( COUNTROWS ( orders ) ) >= 2
        )
    )
RETURN
    DIVIDE ( Repeaters, DISTINCTCOUNT ( orders[user_id] ) )

Conversion Rate =
DIVIDE (
    CALCULATE ( [Sessions], events[event_type] = "purchase" ),
    [Sessions]
)
```

### 13.4 Opening and refreshing the report

1. Run `notebooks/user_info.ipynb` to create `cleaned_data/customer_activity.parquet` if it is not already present.
2. Confirm all eight Parquet files exist in `cleaned_data/`.
3. Open `customer_churn_depi.pbit` in Power BI Desktop.
4. In **Transform data → Data source settings**, replace the template's hard-coded Windows folder with your local `cleaned_data` folder.
5. Refresh the report.

> The repository contains a **template**, not a `.pbix` with embedded data. The report reads the cleaned Parquet exports used by the Silver load plus `customer_activity.parquet` for the churn page; it does not query the Gold schema.

---

## 14. Phase 10 — Machine Learning and MLflow

The ML work is built on the **Gold layer** and tracked in **MLflow**. There are three model families — churn, segmentation, and revenue/profit forecasting — plus the leakage-safe churn benchmark in `notebooks/`.

### 14.1 Loading ML datasets from Gold

`src/depi_project/etl/gold/loader.py` provides:

```python
users, orders, order_items, products = load_ml_datasets()
```

It runs four SQL queries:

- `load_users()` → `gold.dim_user` + `gold.dim_date`
- `load_orders()` → `gold.vw_orders`
- `load_order_items()` → `gold.fact_sales` + `gold.dim_user` + `gold.dim_product`
- `load_products()` → `gold.dim_product` (excluding the unknown row)

This keeps the notebooks decoupled from physical table names and gives them a clean, typed DataFrame contract.

### 14.2 Churn benchmark — `notebooks/customer_churn_prediction.ipynb`

**Goal:** predict whether a customer is **Active** (at least one order in the 365 days before the reference date `2022-06-08`) or **Not Active**, matching the `is_active` label produced by `gold.vw_customer_activity`.

Key methodology:

- **Leakage cutoff:** all features stop at `2021-06-08`; the target describes the following 365 days up to `2022-06-08`.
- **Grain:** one row per customer, built by a single SQL query over Gold.
- **Extraction validation:** schema, one row per customer, no nulls, aggregate cross-checks against an independent item-grain query, target integrity, and a leakage guard (`max |corr(feature, target)| < 0.95`).
- **Outliers:** IQR detection with capping at the 1st/99th percentiles rather than deleting customers.
- **Encoding:** one-hot encoding of categorical features.
- **Split:** stratified 80/20 holdout plus 5-fold stratified cross-validation.
- **Threshold tuning:** on out-of-fold training predictions only; the test set is never used for tuning.
- **Baseline:** majority-class classifier for comparison.

Four models are compared:

| Model | Accuracy | ROC-AUC | PR-AUC | F1 (active) |
|:--|------:|------:|------:|------:|
| Logistic Regression | 0.553 | 0.576 | 0.391 | 0.456 |
| Decision Tree | 0.573 | 0.574 | 0.398 | 0.430 |
| **Random Forest** | **0.584** | **0.585** | **0.418** | **0.424** |
| XGBoost | 0.574 | 0.572 | 0.411 | 0.418 |

**Interpretation:** a ROC-AUC around `0.58` is a **weak ranking signal**, not a production-ready churn model. The value of the notebook is the methodology: a strict feature cutoff, independent aggregation checks, cross-validation, out-of-fold threshold tuning, a baseline comparison, and feature importance consistent with customer behavior. Top features in the committed run are `recency`, `total_profit`, `tenure_days`, `avg_order_value`, `total_revenue`, and `age`.

Committed figures: `reports/eda_*.png`, `reports/roc_curves.png`, `reports/pr_curves.png`, `reports/confusion_matrices.png`, `reports/feature_importance.png`, `reports/model_comparison.png`.

### 14.3 Churn model — `models/Customer churn.ipynb`

This notebook builds a separate churn pipeline and logs it to MLflow:

- **Snapshot:** `2021-06-01`; observation window: the following 365 days.
- **Valid statuses:** `Complete`, `Shipped`.
- **Target:** `Churn` = no order in the observation window.
- **Features (8):** `Recency`, `Total_Orders`, `Total_Items`, `Total_Spent`, `Avg_Order_Value`, `Category_Diversity`, `Avg_Purchase_Gap`, `Account_Age`.
- **Models:** Dummy baseline, Logistic Regression (`class_weight="balanced"` + scaling), Random Forest (`n_estimators=300`, `min_samples_leaf=50`, balanced), Hist Gradient Boosting (`max_depth=3`, `learning_rate=0.03`, `max_iter=200`, balanced).
- **Missing values:** `SimpleImputer(strategy="median", add_indicator=True)`.
- **Evaluation:** 5-fold stratified CV on `roc_auc`, `average_precision`, and `balanced_accuracy`; threshold chosen from the out-of-fold ROC curve.
- **Tracking:** `mlflow.set_tracking_uri("sqlite:///mlflow.db")`, experiment `TheLook_Churn_Prediction`, all four models logged with metrics and serialized artifacts.
- **Interactive prediction:** a manual-input cell validates user input and scores a customer through the trained pipeline.

The Streamlit ML Lab reuses the saved **Logistic Regression** pipeline with **8 exact features** and preserves the **0.491 decision threshold**.

### 14.4 Customer segmentation — `models/Customer_Segmentation.ipynb`

- **Filter:** only `Complete` orders.
- **RFM construction:**
  - **Recency** = days since the customer's last order relative to `max(order date) + 1`.
  - **Frequency** = distinct orders.
  - **Monetary** = total `sale_price`.
- **Preprocessing:** `log1p` transform + `StandardScaler`.
- **Model selection:** elbow method and silhouette scores for `k = 2..10`; clusters compared for `k = 2, 3, 4`; final model `KMeans(n_clusters=4, n_init=10, random_state=42)`.
- **Visualization:** 2D PCA projection (committed run explains ~78.1% of variance).
- **Tracking:** MLflow experiment `TheLook_Customer_Segmentation`; logs `silhouette_score`, `inertia`, customer count, parameters, and a scikit-learn `Pipeline` (`log1p` → `StandardScaler` → `KMeans`).

The Streamlit segmentation studio reuses the saved `KMeans` (`k=4`) RFM pipeline and allows interactive new-customer assignment.

### 14.5 Revenue and profit forecasting — `models/Ecommernce.ipynb`

- **Data:** `Complete` and `Shipped` transactions merged with order dates and product cost.
- **Monthly aggregation:** revenue, profit, orders, units sold; missing months filled with zero.
- **Training window:** months after January 2019 and before June 2022.
- **Feature engineering (18 features):**
  - 3 monthly lags for each of revenue, profit, orders, and units sold (12 features).
  - 3-month rolling means for each metric (4 features).
  - `Month_Number` and `Quarter`.
- **Split:** chronological 80/20 (no shuffling).
- **Models:** `LinearRegression` and `RandomForestRegressor` for both `Monthly_Revenue` and `Monthly_Profit`.
- **Metrics:** MAE, RMSE, R².
- **Tracking:** MLflow experiment `Monthly_Revenue_Forecasting`; revenue models logged to MLflow.

Because `lr_profit` and `rf_profit` originally existed only in notebook memory, `scripts/export_profit_models.py` reproduces the exact feature engineering and chronological split, verifies parity with the persisted revenue models, and exports the profit models to `models/exported/` with joblib so the Streamlit app performs pure inference with zero runtime retraining.

### 14.6 MLflow tracking layout

- **Tracking store:** `models/mlflow.db` (SQLite).
- **Runs and artifacts:** `models/mlruns/` (organized by experiment and run, with `MLmodel`, `model.skops`/`model.pkl`, environment files).
- **Experiments:** `TheLook_Churn_Prediction`, `TheLook_Customer_Segmentation`, `Monthly_Revenue_Forecasting`.
- **Artifacts consumed by Streamlit:** saved skops models, exported profit joblib models, and metadata read from the tracking DB.

---

## 15. Phase 11 — The Streamlit Analytics & ML Platform

The repository includes a dark analytics and machine-learning web application built with **Streamlit** and **Plotly** directly on top of the PostgreSQL Gold schema and the pre-trained ML pipelines.

### 15.1 Pages

| Page | What it provides |
|:--|:--|
| **01 · Command Center** | Executive KPIs (Revenue, Profit, Orders, AOV, Customers, Products, Units Sold), monthly trends, lifecycle mix, category leaders, query-verified observations |
| **02 · Data Explorer** | Server-side SQL discovery, search, column filtering, sorting, and pagination across Gold tables and dbt views |
| **03 · Business Intelligence** | Multi-dimensional analytics studio (Revenue, Product/Brand, Customer/Geo, Orders/Inventory) driven by live date, department, category, brand, and status filters |
| **04 · Machine Learning Lab** | Customer churn, revenue & profit forecasting, and customer segmentation studios |
| **05 · Pipeline Architecture** | Interactive Medallion + Kafka + dbt + ML data-lineage diagram and layer footprint |
| **06 · Pipeline Monitoring** | PostgreSQL health & latency, schema row counts, data freshness, Kafka `stream.state`, dbt `run_results.json`, Parquet inventory, and Airflow REST probe |

### 15.2 ML Lab details

- **Customer Churn Intelligence:** saved `LogisticRegression` pipeline (`SimpleImputer` + `StandardScaler`), 8 exact features, preserved `0.491` decision threshold, and a real Gold customer preset loader.
- **Revenue & Profit Forecasting:** all four pre-trained models (`LinearRegression` and `RandomForestRegressor` for `Monthly_Revenue` and `Monthly_Profit`), 18 exact features with auto-calculated 3-month rolling means and quarters, and an 8-month backtest comparison.
- **Customer Segmentation Studio:** saved `KMeans` (`k=4`) RFM pipeline (`log1p` + `StandardScaler`), 2D PCA projection (~78.1% variance explained), cluster profiles, and interactive new-customer assignment.

### 15.3 Launching

```bash
# Ensure PostgreSQL is running and .env is configured
uv run streamlit run streamlit_app/app.py
```

Open **http://localhost:8501**.

The app's configuration lives in `streamlit_app/.streamlit/config.toml` (dark theme, headless server, usage stats disabled).

---

## 16. End-to-End Runbook

### Option A — Manual pipeline (recommended for a first run)

#### Step 0 · Install and configure

```bash
git clone https://github.com/amretman77/depi-project.git
cd depi-project

uv sync
uv pip install jupyterlab ipykernel
uv run python -m ipykernel install --user --name depi --display-name "Python (depi)"
mkdir -p cleaned_data

cp .env.example .env
# Edit DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD
```

Verify the connection:

```bash
uv run python -m depi_project.dbconnection.connection
# Connected: 1
```

#### Step 1 · Clean the source tables

```bash
uv run jupyter lab notebooks/
```

Run these seven notebooks (any order, they all read from Bronze):

1. `distribution_centers.ipynb`
2. `users.ipynb`
3. `products.ipynb`
4. `inventory_items.ipynb`
5. `orders.ipynb`
6. `order_items.ipynb`
7. `events.ipynb`

Then run `user_info.ipynb` to create `cleaned_data/customer_activity.parquet` for Power BI. Do **not** run `customer_churn_prediction.ipynb` yet; it needs Gold.

#### Step 2 · Validate the cleaned files

```bash
uv run jupyter lab validation/01_schema_validation.ipynb
```

Expected output: four CSV reports in `validation/reports/`.

#### Step 3 · Load Silver incrementally

```bash
uv run python -m depi_project.etl.silver.load_script
```

The loader creates the `silver` schema, reads each Parquet file, deduplicates by primary key, filters rows after `MAX(pk)`, and appends in 10,000-row chunks. Re-running against the same Parquet snapshot is safe.

#### Step 4 · Stream events through Kafka (optional)

```bash
cd airflow
docker compose up -d kafka
cd ..

uv pip install kafka-python-ng
export KAFKA_BOOTSTRAP=localhost:9094

uv run python -m depi_project.streaming.producer
uv run python -m depi_project.streaming.consumer
```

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
```

#### Step 7 · Verify

```bash
uv run pytest tests/ -v
```

#### Step 8 · Serve

- Open `powerbi/customer_churn_depi.pbit`, update the Parquet folder, and refresh.
- Run `notebooks/customer_churn_prediction.ipynb` for the churn benchmark.
- Run `uv run streamlit run streamlit_app/app.py` for the web platform.

### Option B — Airflow

```bash
cp docs/airflow-compose.override.example.yml airflow/docker-compose.override.yaml
cd airflow
docker compose up -d --build
```

Open **http://localhost:8080**, unpause `depi_notebooks_to_silver`, and trigger a run. The DAG executes the seven cleaning notebooks, checks the Parquet outputs, loads Silver, and runs the Kafka send/read pair. It does not run validation, Gold, dbt, Power BI, or ML.

### Execution checklist

| Checkpoint | Expected result |
|:--|:--|
| Connection | `Connected: 1` |
| Cleaning | 7 Parquet files in `cleaned_data/` |
| Validation | 4 CSV reports in `validation/reports/` |
| Silver | 7 tables; `silver.events` = 2,420,738 rows |
| Stream | `gold.fact_stream_events_hourly` gains hourly rows per run |
| Gold | 3 facts + 6 dimensions + `vw_customer_activity` + stream aggregate |
| dbt | 10 views in the target schema |
| Tests | test suite passes |
| Power BI | 3 pages refresh successfully |
| Streamlit | 6 pages render at `localhost:8501` |

---

## 17. Results and Insights

### 17.1 Business results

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

### 17.2 Machine learning results

The committed churn benchmark compares four classifiers on customer-level features built from orders before the cutoff:

| Model | Accuracy | ROC-AUC | PR-AUC | F1 (active) |
|:--|------:|------:|------:|------:|
| Logistic Regression | 0.553 | 0.576 | 0.391 | 0.456 |
| Decision Tree | 0.573 | 0.574 | 0.398 | 0.430 |
| **Random Forest** | **0.584** | **0.585** | **0.418** | **0.424** |
| XGBoost | 0.574 | 0.572 | 0.411 | 0.418 |

A ROC-AUC around `0.58` is a weak ranking signal; the notebook's contribution is the rigorous, leakage-safe methodology rather than a production-grade model.

### 17.3 Data quality results

- **7/7 primary keys** are null-free and duplicate-free in the cleaned snapshot.
- **9/9 declared foreign-key relationships** have zero orphans.
- **6/7 schemas** match exactly; `inventory_items` adds the derived `available` flag.
- Missing values are concentrated in lifecycle timestamps and guest events, and are documented rather than silently imputed.
- The notebook extraction cross-check and leakage guard pass before modeling.

### 17.4 Scope and caveats

These are descriptive results from a fixed snapshot, not causal claims. There is no real-time ingestion — the Kafka branch is a bounded batch — no SLA, no production scheduler for Gold/dbt/BI, and no model monitoring. The ML result should be treated as a benchmark, not a deployed decision system.

---

## 18. Known Limitations and Caveats

1. **No Bronze ingestion script in the repo.** The Kaggle → Bronze upload happened before the repository boundary.
2. **Validation reports issues; it does not fail the pipeline.** Quality gates are on the roadmap.
3. **The Airflow DAG does not run validation, Gold, dbt, Power BI, or ML.** It stops after the Kafka read.
4. **The Kafka path is a bounded batch bridge**, not a continuous streaming service. Only `events` are streamed, and the hourly aggregate is not consumed by dbt, Power BI, or ML.
5. **`kafka-python-ng` is not declared in `pyproject.toml`**, so local streaming runs need an explicit install.
6. **The Power BI artifact is a `.pbit` template**, not a `.pbix` with embedded data.
7. **dbt has no tests, sources, or snapshots.** `dbt test` has nothing to run.
8. **The Silver high-water mark is text-based.** It assumes monotonically ordered source keys.
9. **Invalid timestamp orderings are logged, not corrected.** Gold maps missing lifecycle dates to the `-1` unknown key.
10. **`customer_reviews` is defined but never produced or loaded.**
11. **Gold is a full rebuild.** `DROP SCHEMA ... CASCADE` means it is not safe for a warehouse you cannot recreate.
12. **The ML benchmark is weak and not deployed.** It has no monitoring or retraining loop.
13. **No end-to-end integration test** runs the full pipeline against PostgreSQL.

---

## 19. Future Roadmap

| Priority | Improvement | Why it matters |
|:--|:--|:--|
| **High** | Extend the Airflow DAG to validation, Gold, dbt, and a BI refresh | The orchestration boundary is the biggest operational gap |
| **High** | Add dbt tests, `sources.yml`, and exposures | Make the analytics layer self-verifying and lineage-aware |
| **High** | Extend CI with SQL linting and a dbt build against ephemeral PostgreSQL | CI currently parses dbt but does not execute the models |
| **Medium** | Promote the Kafka bridge to a continuous consumer and feed the aggregate into dbt/BI | Turn the streaming demo into an operational event path |
| **Medium** | Add producer/consumer tests and declare `kafka-python-ng` | Close the streaming dependency and test gap |
| **Medium** | Replace the full Gold rebuild with merge/upsert facts | Reduce runtime and enable incremental refreshes |
| **Medium** | Replace the text-based `MAX(pk)` watermark with a numeric sequence or ingestion timestamp | Make Silver loads safe for non-monotonic or UUID keys |
| **Medium** | Convert cleaning notebooks to parameterized scripts | Make the pipeline fully headless and testable end to end |
| **Medium** | Add an integration test against a disposable PostgreSQL instance | Cover the loader and Gold SQL, not just mocked units |
| **Medium** | Parameterize the Power BI Parquet path and commit a `.pbix` + screenshot | Improve reproducibility and portfolio presentation |
| **Medium** | Persist the churn model and add monitoring/retraining | Turn the benchmark into an operable ML artifact |
| **Low** | Add data-quality gates that fail the pipeline | Validation currently reports but does not block |
| **Low** | Add partitioned Parquet and incremental transformations | Prepare for larger data volumes |
| **Low** | Define a Bronze ingestion contract | Make the source boundary explicit and testable |

---

## 20. Glossary

| Term | Meaning |
|:--|:--|
| **Medallion architecture** | A layered data design: Bronze (raw) → Silver (clean) → Gold (modeled) |
| **Fact table** | A table of measurable events, usually with foreign keys and numeric measures |
| **Dimension table** | A table of descriptive attributes used for filtering and grouping |
| **Grain** | What one row in a table represents |
| **Star schema** | One fact table surrounded by dimensions |
| **Galaxy schema** | Multiple fact tables sharing conformed dimensions |
| **Conformed dimension** | A dimension reused consistently across multiple facts |
| **Surrogate key** | A system-generated integer key (e.g. `user_key`) used for joins |
| **Degenerate dimension** | A business identifier kept on the fact table (e.g. `order_id`) |
| **High-water mark** | The maximum key already loaded, used to find new rows |
| **Idempotent** | Safe to run repeatedly with the same result |
| **Parquet** | A compressed, columnar file format optimized for analytics |
| **Kafka** | A distributed event log; here it carries a bounded batch of cleaned events |
| **Consumer group** | A named set of Kafka consumers that share offsets |
| **dbt** | A SQL transformation framework that builds and documents models |
| **Data leakage** | Using information from the future/target period in model features |
| **ROC-AUC** | A ranking metric for classifiers across all thresholds |
| **PR-AUC** | Precision-recall area, useful for imbalanced targets |
| **RFM** | Recency, Frequency, Monetary value — the basis of the segmentation model |

---

## Appendix A — Environment Variables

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
| `STREAM_BATCH_SIZE` | `100000` in code | Producer |

The defaults target the Compose network. From the host, set `KAFKA_BOOTSTRAP=localhost:9094`. These variables are read directly by `streaming/common.py` and are not listed in `.env.example`.

### dbt

The dbt profile is separate from `.env`. The example profile reads `DB_*` through `env_var()` and sets `schema: gold`:

```bash
set -a && source .env && set +a
```

### Power BI

The report has no environment file. Its Parquet source path is configured in **Data source settings** inside Power BI Desktop.

---

## Appendix B — Expected Checkpoints

| Object | Expected rows | Verified in |
|:--|------:|:--|
| `silver.events` | 2,420,738 | live warehouse |
| `gold.fact_events` | 2,420,738 | SQL sanity check |
| `gold.fact_inventory` | 487,901 | SQL sanity check |
| `gold.fact_sales` | 180,952 | SQL sanity check |
| `gold.dim_user` | 100,001 | 100,000 users + Guest |
| `gold.dim_product` | 29,121 | 29,120 products + Unknown |
| `gold.vw_customer_activity` | 79,894 | SQL sanity check |
| `gold.fact_stream_events_hourly` | one row per date / hour / event profile | Airflow task logs |

---

## Appendix C — Documentation Index

| Document | Purpose |
|:--|:--|
| `README.md` | Canonical project overview, architecture, setup, results |
| `docs/PROJECT_GUIDE.md` | Plain-English walkthrough of the whole warehouse |
| `docs/data-cleaning-and-silver-layer.md` | Detailed source data, cleaning, validation, and Silver loader reference |
| `docs/FULL_PROJECT_WALKTHROUGH.md` | This end-to-end narrative, including team roles and the Kaggle → Bronze step |
| `depi_dbt/depi_analytics_new/README.md` | dbt project, models, prerequisites, and commands |
| `powerbi/Customer_Churn_PowerBI_Documentation.docx` | Power BI pages, measures, DAX appendix, and findings |
| `docs/dbt-profiles.example.yml` | dbt profile template |
| `docs/airflow-compose.override.example.yml` | Airflow Compose override template |
| `validation/reports/*.csv` | Machine-readable quality evidence |
| `reports/*.png` | Committed EDA and model evaluation figures |

---

<div align="center">

**DEPI E-Commerce Data Warehouse — from raw Kaggle CSVs to a trustworthy, modeled, and served analytics platform.**

*Ziad Khaled · Ahmed Ayman · Malak Ashraf · Amr Mostafa · Omar Hassan · Mennatullah Hesham*

</div>
