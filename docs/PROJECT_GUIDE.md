<div align="center">

# 🧭 The DEPI Project Guide

### *Understand the entire data warehouse in about 10 minutes.*

*A plain-English companion to the [README](../README.md).*

</div>

---

## 👋 Who is this for?

This guide is for anyone who opens this repository and thinks:

> *"Okay… there are notebooks, Parquet files, SQL schemas, dbt models, and an ML notebook. Where do I even start?"*

You do **not** need to be a data engineer. If you know what a table and a `JOIN` are, you can follow along. We'll build the mental model first, then walk through the code.

**By the end you will know:**

- What problem this project solves
- What Bronze, Silver, and Gold actually mean
- How a single customer order travels through the pipeline
- How to read the galaxy schema
- How to run the project yourself
- Where to change things without breaking anything

---

## ⚡ The 60-second version

This project takes raw e-commerce data — customers, orders, products, inventory, and website events — and turns it into a **trustworthy analytics warehouse**.

```text
Raw operational data
        ↓
🥉 Bronze   keep it exactly as it arrived
        ↓
🥈 Silver   clean it, type it, deduplicate it
        ↓
🥇 Gold     model it for business questions
        ↓
📊 Analytics + 🤖 Machine Learning
```

A separate **Kafka branch** replays cleaned website events from `silver.events` and aggregates them into `gold.fact_stream_events_hourly`. It is a bounded demonstration path, not part of the core Gold model.

The final warehouse contains **3 core fact tables**, **6 dimensions**, and a **stream aggregate**, built from **3.4 million cleaned records**. Analysts can then ask questions like *"Which category has the best margin?"* or *"Which customers are about to churn?"* without touching raw data.

---

## 🍳 A mental model: the data kitchen

Think of the pipeline as a restaurant kitchen.

| Layer | Kitchen analogy | In this project |
|:--|:--|:--|
| 🥉 **Bronze** | The delivery boxes | Raw tables copied from the source system |
| 🧹 **Cleaning notebooks** | Washing, chopping, tasting | Cast types, drop unused columns, handle nulls, dedupe |
| 📦 **Parquet** | Labeled containers in the fridge | A stable, replayable hand-off between exploration and loading |
| 🥈 **Silver** | Prepped ingredients | Clean, typed, unique rows in PostgreSQL |
| 🥇 **Gold** | Plated dishes | Facts and dimensions ready for analysis |
| 📊 **dbt marts** | The menu | Curated views like monthly sales and customer segments |
| 🤖 **ML** | The food critic | Predicts customer activity from the prepared data |

The important idea: **each layer has one job**. Raw data is never "fixed in place," and business logic never reaches back into raw tables.

---

## 🚶 Follow one order through the warehouse

Let's follow a fictional customer, **Mona**, who buys a pair of shoes.

### 1️⃣ The order arrives in Bronze

Mona's actions create rows in the source system:

- a row in `bronze.users` (her profile)
- a row in `bronze.orders` (the order)
- a row in `bronze.order_items` (the shoes)
- several rows in `bronze.events` (she browsed first)

Nothing is changed. Bronze is a faithful copy.

### 2️⃣ A notebook cleans the data

The cleaning notebooks load the tables with `load_table("bronze", "orders")` and then:

- cast IDs to strings
- remove internal columns such as `_ingested_at`
- check missing values and duplicates
- combine `first_name` + `last_name` into `full_name`
- validate date ordering (`created_at ≤ shipped_at ≤ delivered_at ≤ returned_at`)
- label event rows as `guest` or `registered`

The result is written to `cleaned_data/orders.parquet`, `cleaned_data/users.parquet`, and so on.

### 3️⃣ Validation audits the result

Before loading, `validation/01_schema_validation.ipynb` checks:

- does each table have the expected columns?
- are primary keys unique and non-null?
- do foreign keys point to real parents?
- which columns are missing values, and how often?

The answers are saved as CSV reports — evidence, not vibes.

### 4️⃣ Silver loads only new rows

`uv run python -m depi_project.etl.silver.load_script` reads each Parquet file and asks the database:

```sql
SELECT MAX(order_id) FROM silver.orders;
```

Only rows **after** that high-water mark are appended. Duplicates are removed first, and the read + insert happen in the same transaction. Re-running the loader is safe.

### 5️⃣ Gold turns rows into a model

`sql/gold/galaxy_schema_etl.sql` builds the dimensional model:

- **`dim_user`** gets Mona's age group, gender, and acquisition source.
- **`dim_product`** gets the shoes' brand, category, and price.
- **`dim_date`** gets the order date as a reusable calendar key.
- **`fact_sales`** records the sale price and profit for Mona's order item.
- **`fact_events`** records her browsing events, linked to the same dimensions.

Mona is now a `user_key`, her shoes are a `product_key`, and her purchase is a measurable row in `fact_sales`.

### 6️⃣ Analytics and ML consume the model

An analyst joins `fact_sales` to `dim_product` to calculate category revenue. The ML notebook joins `fact_sales`, `dim_user`, and `dim_date` to build customer-level churn features.

**Mona's data never gets cleaned twice.** Every consumer starts from the same trusted model.

```mermaid
sequenceDiagram
    autonumber
    participant Dev as 👩‍💻 You
    participant NB as 📓 Cleaning notebook
    participant B as 🥉 Bronze
    participant P as 📦 Parquet
    participant S as 🥈 Silver
    participant G as 🥇 Gold
    participant A as 📊 Analytics / 🤖 ML

    Dev->>NB: Run notebook
    NB->>B: SELECT * FROM bronze.table
    B-->>NB: Raw rows
    NB->>NB: Validate · cast · dedupe
    NB->>P: Write cleaned_data/table.parquet
    Dev->>S: Run silver loader
    P-->>S: Rows after MAX(pk)
    Dev->>G: Run galaxy SQL
    S-->>G: Dimensions + facts
    G-->>A: Query-ready model
```

---

## 🗂️ The cast of tables

### Tables you'll meet (Bronze → Silver)

| Table | Grain | Why it matters |
|:--|:--|:--|
| `users` | One row per customer | Demographics and acquisition source |
| `orders` | One row per order | Lifecycle timestamps and status |
| `order_items` | One row per line item | Revenue, product, and inventory link |
| `products` | One row per product | Catalog, category, brand, pricing |
| `inventory_items` | One row per inventory unit | Stock, cost, and sold status |
| `distribution_centers` | One row per warehouse | Fulfillment geography |
| `events` | One row per event | Clickstream behavior and traffic source |
| `customer_reviews` | One row per review | Ratings and review text |
| `customer_activity` | One row per customer | Derived first/last order + recency |

> `customer_reviews` and `customer_activity` are defined in the Silver DDL but are not created or loaded by the current pipeline; customer activity is derived in Gold as `gold.vw_customer_activity`. The Kafka branch reads `silver.events` and writes only to `gold.fact_stream_events_hourly`, keeping its cursors in `stream.state`.

> **Grain** means *"what does one row represent?"* Always know the grain before you join.

### Gold tables

**Facts** answer *what happened and how much?*

| Fact | One row = | Measures |
|:--|:--|:--|
| `fact_sales` | One order item | `sale_price`, `cost`, `profit` |
| `fact_inventory` | One inventory unit | `cost`, `available`, `is_sold` |
| `fact_events` | One user event | `event_ts`, `sequence_number` |

**Dimensions** answer *who, what, where, when?*

`dim_date`, `dim_user`, `dim_product`, `dim_location`, `dim_distribution_center`, `dim_event_profile`.

**View:** `vw_customer_activity` summarizes first/last order, recency, and an `is_active` flag per customer.

**Stream aggregate:** `fact_stream_events_hourly` is populated by the Kafka consumer, not the Gold ETL. One row per date / hour / event profile, with an `event_count`. A Gold rebuild recreates it empty; reset the consumer offset (or replay with `rebuild_consumer`) to refill it.

---

## 🔑 How to read the galaxy schema

A **star schema** has one fact surrounded by dimensions. A **galaxy schema** has *multiple* facts sharing the same dimensions — which is exactly what happens here.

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
```

### Four rules that make it click

1. **Facts are events; dimensions are nouns.**
   A sale is an event. A product is a noun. A click is an event. A browser is a noun.

2. **Facts hold numbers you can add up.**
   `sale_price`, `profit`, `cost`, `available`. You can `SUM()` them across rows.

3. **Dimensions hold descriptions you filter and group by.**
   Category, brand, age group, country, month. You `GROUP BY` them.

4. **Every fact points to dimensions through keys.**
   `fact_sales.user_key → dim_user.user_key`. Those keys are integers, not business IDs, which keeps joins fast and consistent.

### Why `-1` matters

Every dimension has an unknown member:

| Dimension | Unknown row |
|:--|:--|
| `dim_user` | `user_key = -1`, name = "Guest" |
| `dim_product` | `product_key = -1`, name = "Unknown" |
| `dim_date` | `date_key = -1`, name = "Unknown" |

This means a fact row **always** has a valid dimension key. Guest events and missing ship dates don't break foreign keys — they map to a deliberate "Unknown" member. Analysts can decide whether to include or exclude it.

---

## 🧱 How the code is organized

```text
src/depi_project/
├── cleaning/check.py          → reusable validation functions
├── dbconnection/connection.py → one cached SQLAlchemy engine
├── etl/
│   ├── bronze/loader.py       → load_table(schema, table)
│   └── silver/load_script.py  → incremental Parquet → Silver
└── streaming/
    ├── common.py              → topic, bootstrap, batch size, state DDL
    ├── producer.py            → silver.events → thelook.events
    ├── consumer.py            → thelook.events → gold.fact_stream_events_hourly
    └── rebuild_consumer.py    → replay topic → same aggregate
```

| File | Read it when you want to… |
|:--|:--|
| `cleaning/check.py` | Understand how data is profiled and validated |
| `dbconnection/connection.py` | Change database credentials or pooling |
| `etl/bronze/loader.py` | See how notebooks read source tables |
| `etl/silver/load_script.py` | Add a table to the Silver load or debug incremental loads |
| `streaming/producer.py` | See how the Kafka batch and cursor are managed |
| `streaming/consumer.py` | Understand the hourly aggregation and offset-commit behavior |
| `streaming/rebuild_consumer.py` | Replay the topic into the aggregate with a separate offset |
| `sql/silver/create/schema.sql` | Inspect Silver column types |
| `sql/gold/galaxy_schema_etl.sql` | Understand or change the dimensional model |
| `depi_dbt/.../models/*.sql` | See the business-facing analytics layer |
| `tests/` | See the expected behavior of every function |

### The loader in one paragraph

`load_script.py` defines a `TABLES` dictionary mapping each table to its primary key. For each table it:

1. finds the Parquet file (or skips it);
2. reads it and drops duplicate primary keys, keeping the last;
3. opens a transaction and finds `MAX(pk)` in Silver;
4. filters to rows greater than that value;
5. appends them in chunks of 10,000 using `method="multi"`.

That's the whole incremental strategy. Simple, transparent, and idempotent.

---

## ▶️ Run it yourself

```bash
# 0. Install
uv sync
cp .env.example .env      # then fill in DB credentials

# 1. Clean & export
uv run jupyter lab notebooks/
# Run the 8 cleaning notebooks (distribution_centers → user_info)

# 2. Validate
uv run jupyter lab validation/01_schema_validation.ipynb

# 3. Load Silver
uv run python -m depi_project.etl.silver.load_script

# 4. Stream events through Kafka (optional; requires Gold from Step 5)
cd airflow && docker compose up -d kafka && cd ..
uv pip install kafka-python-ng
export KAFKA_BOOTSTRAP=localhost:9094
uv run python -m depi_project.streaming.producer
uv run python -m depi_project.streaming.consumer
# optional replay into an empty aggregate table
uv run python -m depi_project.streaming.rebuild_consumer

# 5. Build Gold
set -a && source .env && set +a
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
     -f sql/gold/galaxy_schema_etl.sql

# 6. Build analytics marts (optional)
cd depi_dbt/depi_analytics_new
dbt run

# 7. Test
cd ../..
uv run pytest tests/ -v
```

> ⚠️ The Gold SQL starts with `DROP SCHEMA IF EXISTS gold CASCADE`. It is a **full rebuild**, not an incremental merge. Don't run it against a warehouse you can't recreate.

> The Kafka consumer reads `gold.dim_date` and `gold.dim_event_profile` and writes `gold.fact_stream_events_hourly`, so run Step 5 before the consumer if Gold does not exist. The producer alone only needs `silver.events`.

---

## 🧪 What "trustworthy" means here

Trust is built in three places:

### 1. Validation before loading

The validation notebook checks schema, primary keys, foreign keys, and missing values, then writes CSV reports. You can open the reports and see the evidence.

### 2. Guards inside the loader

- Duplicate primary keys are removed before insert.
- Null IDs are impossible to silently insert (the primary key is the filter).
- Rows are sorted by key before appending.
- Each table loads in its own transaction.

### 3. Tests around the behavior

The 81 pytest tests cover:

- cleaning helpers and error handling
- engine configuration
- Bronze loading contract
- Silver incremental filtering, dedupe, sort order, and schema creation
- Gold → ML dataset loading and error handling
- Streamlit input validation, ML inference parity, SQL services, and page smoke tests

The core ETL/cleaning suite runs without a live database.

---

## 📊 From warehouse to insight

Once Gold exists, the dbt models answer common business questions:

| Question | Mart |
|:--|:--|
| How is revenue trending? | `vw_monthly_sales` |
| Who are our best customers? | `vw_customer_segments` |
| Which categories make money? | `vw_category_performance` |
| Which brands have the best margin? | `vw_brand_performance` |
| What is selling out? | `vw_inventory_status` |
| Where are our customers? | `vw_sales_by_location` |
| How long does delivery take? | `vw_orders` |

The ML notebook goes one step further: it asks *"which customers will still be active a year from now?"* and compares four models with a leakage-safe feature cutoff.

---

## 🧯 Troubleshooting

| Symptom | Likely cause | Fix |
|:--|:--|:--|
| `ModuleNotFoundError: depi_project` | Package not installed in the env | Run `uv sync` from the repo root |
| `parquet file not found, skipped` | Cleaning notebooks haven't run | Run the notebooks to create `cleaned_data/` |
| `no new rows` | Silver already has every row in the file | Expected — the high-water mark is working |
| `FileNotFoundError: Parquet directory not found` | `cleaned_data/` is missing | Run at least one cleaning notebook |
| Database connection error | Missing or wrong `.env` | Check `DB_*` values and run `python -m depi_project.dbconnection.connection` |
| Foreign-key violation in Gold | Orphan keys in Silver | Re-run the validation notebook and inspect `foreign_key_report.csv` |
| `dbt` can't find a profile | No `~/.dbt/profiles.yml` entry | Add a `depi_analytics_new` profile pointing at PostgreSQL |
| `ModuleNotFoundError: kafka` | The client is not in the uv environment | Run `uv pip install kafka-python-ng` |
| `NoBrokersAvailable` outside Docker | The producer is using the in-cluster default | Set `KAFKA_BOOTSTRAP=localhost:9094` and start the `kafka` Compose service |
| Mermaid diagram doesn't render | Viewer doesn't support Mermaid | View the README on GitHub, or open `sql/gold/galaxy_schema.svg` |

---

## 📚 Glossary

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
| **Consumer group** | A named set of Kafka consumers that share offsets; this project uses `depi-events-hourly` (and `depi-events-hourly-rebuild` for replay) |
| **dbt** | A SQL transformation framework that builds and documents models |
| **Data leakage** | Using information from the future/target period in model features |
| **ROC-AUC** | A ranking metric for classifiers across all thresholds |
| **PR-AUC** | Precision-recall area, useful for imbalanced targets |

---

## 🎓 What this project demonstrates

If you're reviewing this as a portfolio project, here is what it shows:

- **End-to-end ownership** — from ingestion to analytics and ML
- **Dimensional modeling** — facts, dimensions, grains, surrogate keys, unknown members
- **Data quality discipline** — validation reports and reusable checks
- **Production habits** — idempotent loads, transactions, environment config, tests
- **Event streaming** — a bounded Kafka producer/consumer with cursor tracking, hourly aggregation, and ordered offset commits
- **Analytics engineering** — dbt marts with real business logic
- **ML maturity** — leakage guards, cross-validation, threshold tuning, baseline comparison
- **ML tracking & serving** — MLflow-tracked churn, segmentation, and forecasting models reused by a six-page Streamlit platform
- **Communication** — documented decisions, diagrams, and a reproducible setup

---

## 🚀 Where to go next

1. **Explore the model** — open [`sql/gold/galaxy_schema.svg`](../sql/gold/galaxy_schema.svg) and trace one fact to its dimensions.
2. **Run one query** — try the revenue-by-category example in the [README](../README.md#example-analytical-queries).
3. **Read the loader** — [`src/depi_project/etl/silver/load_script.py`](../src/depi_project/etl/silver/load_script.py) is only ~70 lines.
4. **Open the ML notebook** — see how warehouse tables become a leakage-safe feature set.
5. **Launch the Streamlit app** — `uv run streamlit run streamlit_app/app.py` for KPIs, exploration, ML inference, and monitoring.
6. **Improve something** — pick an item from the roadmap and open a PR.

---

<div align="center">

**You now understand the project. Go build something with it. 🚀**

[← Back to the README](../README.md)

</div>
