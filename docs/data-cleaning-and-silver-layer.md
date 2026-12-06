# Data, Cleaning, and Silver Layer Documentation

This document describes the source data, how it is extracted from the Bronze
layer, the cleaning transformations applied in the notebooks, and how the
cleaned data is loaded into the Silver layer.

---

## 1. Overview

The pipeline follows a medallion architecture:

```
Bronze (source PostgreSQL)
        │  load_table()
        ▼
Cleaning notebooks (Pandas)
        │  to_parquet()
        ▼
cleaned_data/*.parquet
        │  load_script.py  (incremental append by MAX(primary key))
        ▼
Silver (PostgreSQL)
        │  galaxy_schema_etl.sql
        ▼
Gold (galaxy schema)
```

- **Bronze** — raw tables stored in the source PostgreSQL database.
- **Cleaning** — one Jupyter notebook per table reads Bronze, validates and
  standardizes it, then writes a Parquet file to `cleaned_data/`.
- **Silver** — a Python loader reads the Parquet files and appends only new
  rows into the `silver` PostgreSQL schema using `MAX(primary key)`.

---

## 2. The Data

### 2.1 Source tables

The Bronze schema contains the following tables used by the pipeline:

| Table | Rows | Cleaned columns | Description |
|-------|-----:|----------------:|-------------|
| `events` | 2,420,738 | 14 | User browsing and interaction events |
| `inventory_items` | 487,901 | 12 | Individual product inventory units |
| `order_items` | 180,952 | 7 | Line items belonging to orders |
| `orders` | 124,923 | 8 | Customer orders and lifecycle timestamps |
| `users` | 100,000 | 12 | Customer profiles and demographics |
| `products` | 29,120 | 8 | Product catalog |
| `distribution_centers` | 10 | 2 | Warehouse locations |
| `customer_activity` | 79,894 | 4 | Derived table: first/last order per user |

> `customer_activity` is not a Bronze table. It is derived during cleaning from
> the cleaned `orders` and `users` Parquet files (see section 3.8).

### 2.2 Raw (Bronze) columns removed during cleaning

The raw tables contain operational/ingestion columns that are not part of the
analytical model:

| Raw column(s) | Found in | Action |
|---------------|----------|--------|
| `_ingested_at` | all tables | Dropped |
| `latitude`, `longitude` | `users`, `distribution_centers` | Dropped |
| `first_name`, `last_name` | `users` | Combined into `full_name`, then dropped |
| `gender` | `orders` | Dropped (kept in `users`) |
| `sku` | `products` | Dropped |
| `product_sku` | `inventory_items` | Dropped |
| `created_at`, `shipped_at`, `delivered_at`, `returned_at` | `order_items` | Validated, then dropped |

### 2.3 Cleaned column reference

**`users`**

| Column | Type |
|--------|------|
| `id` | string |
| `full_name` | string |
| `email` | string |
| `age` | integer |
| `gender` | string |
| `state` | string |
| `street_address` | string |
| `postal_code` | string |
| `city` | string |
| `country` | string |
| `traffic_source` | string |
| `created_at` | timestamp |

**`orders`**

| Column | Type |
|--------|------|
| `order_id` | string |
| `user_id` | string |
| `status` | string |
| `created_at` | timestamp |
| `returned_at` | timestamp |
| `shipped_at` | timestamp |
| `delivered_at` | timestamp |
| `num_of_item` | integer |

**`order_items`**

| Column | Type |
|--------|------|
| `id` | string |
| `order_id` | string |
| `user_id` | string |
| `product_id` | string |
| `inventory_item_id` | string |
| `status` | string |
| `sale_price` | float |

**`products`**

| Column | Type |
|--------|------|
| `id` | string |
| `cost` | float |
| `category` | string |
| `name` | string |
| `brand` | string |
| `retail_price` | float |
| `department` | string |
| `distribution_center_id` | string |

**`inventory_items`**

| Column | Type |
|--------|------|
| `id` | string |
| `product_id` | string |
| `created_at` | timestamp |
| `sold_at` | timestamp |
| `cost` | float |
| `product_category` | string |
| `product_name` | string |
| `product_brand` | string |
| `product_retail_price` | float |
| `product_department` | string |
| `product_distribution_center_id` | string |
| `available` | integer |

**`events`**

| Column | Type |
|--------|------|
| `id` | string |
| `user_id` | string |
| `sequence_number` | integer |
| `session_id` | string |
| `created_at` | timestamp |
| `ip_address` | string |
| `city` | string |
| `state` | string |
| `postal_code` | string |
| `browser` | string |
| `traffic_source` | string |
| `uri` | string |
| `event_type` | string |
| `user_type` | string |

**`distribution_centers`**

| Column | Type |
|--------|------|
| `id` | string |
| `name` | string |

**`customer_activity`** (derived)

| Column | Type |
|--------|------|
| `user_id` | string |
| `first_order_date` | timestamp |
| `last_order_date` | timestamp |
| `days_since_last_order` | integer |

---

## 3. How the Data Was Loaded (Extraction)

### 3.1 Database connection

`src/depi_project/dbconnection/connection.py` builds a cached SQLAlchemy engine
from environment variables loaded from `.env`:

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

Required environment variables:

```env
DB_HOST=localhost
DB_PORT=5432
DB_NAME=depi_db
DB_USER=your_username
DB_PASSWORD=your_password
```

`get_engine()` is decorated with `lru_cache(maxsize=1)`, so one engine is
created per process. `pool_pre_ping=True` avoids stale connections.

### 3.2 Reading a Bronze table

`src/depi_project/etl/bronze/loader.py` exposes `load_table(schema, table)`,
which runs `SELECT * FROM "schema"."table"` through Pandas:

```python
def load_table(schema: str, table: str) -> pd.DataFrame:
    engine = get_engine()
    query = text(f'SELECT * FROM "{schema}"."{table}"')
    with engine.connect() as connection:
        df = pd.read_sql(query, connection)
    return df
```

Each cleaning notebook starts with:

```python
from depi_project.etl.bronze.loader import load_table
from depi_project.cleaning.check import *
import pandas as pd

df = load_table("bronze", "<table>")
```

### 3.3 Reusable cleaning/validation helpers

`src/depi_project/cleaning/check.py` provides functions reused by every
notebook:

| Function | Purpose |
|----------|---------|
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

Most notebooks call `categorical_validity_checks`, `get_information`,
`check_missing_values`, `check_duplicates`, and `check_data_type` before
exporting.

### 3.4 Standard workflow inside each notebook

1. Load the raw table from Bronze with `load_table("bronze", "<table>")`.
2. Run validation helpers and inspect the data.
3. Cast identifier columns to string.
4. Drop ingestion/operational columns.
5. Apply table-specific transformations.
6. Export to `cleaned_data/<table>.parquet` with `index=False`.

---

## 4. Cleaning Process (Per Table)

### 4.1 `distribution_centers`

- Cast `id` to string.
- Drop `latitude`, `longitude`, and `_ingested_at`.
- Export `cleaned_data/distribution_centers.parquet`.

Result: `id`, `name` (10 rows).

### 4.2 `events`

- Cast `id` to string.
- Cast `user_id` to `Int64` then to string, preserving nulls.
- Create `user_type`:
  - `"registered"` for every row by default.
  - `"guest"` where `user_id` is null.
- Drop `_ingested_at`.
- Export `cleaned_data/events.parquet`.

This produces the ~46% null `user_id` values seen in validation as the
`guest` event population.

### 4.3 `inventory_items`

- Cast `id`, `product_id`, and `product_distribution_center_id` to string.
- Drop `product_sku` and `_ingested_at`.
- Round `cost` and `product_retail_price` to 2 decimals.
- Replace empty strings `""` with `"N/A"`.
- Derive `available`:
  ```python
  df["available"] = (
      df["sold_at"].isna().astype(int)
      .groupby(df["product_id"])
      .transform("sum")
  )
  ```
  i.e. the number of unsold units for the same `product_id`.
- Export `cleaned_data/inventory_items.parquet`.

The notebook also derives a **temporary product extract** from
`inventory_items` for a selected list of 26 `product_id`s. It renames
`product_*` columns to the `products` shape, normalizes NA-like tokens
(`n/a`, `na`, `none`, `null`, `""`) to `"unknown"`, deduplicates, and writes
`cleaned_data/temp.parquet`. This file is a helper artifact only and is
explicitly excluded from the Silver load.

### 4.4 `orders`

- Cast `order_id` and `user_id` to string.
- Drop `_ingested_at` and `gender`.
- Validate timestamp ordering and count invalid rows:
  - `created_at > shipped_at`
  - `shipped_at > delivered_at`
  - `delivered_at > returned_at`
- Export `cleaned_data/orders.parquet`.

Note: invalid timestamp rows are **logged, not removed**. Nulls in
`returned_at`, `delivered_at`, and `shipped_at` are expected and preserved.

### 4.5 `order_items`

- Cast `id`, `order_id`, `user_id`, `product_id`, and `inventory_item_id`
  to string.
- Drop `_ingested_at`.
- Round `sale_price` to 2 decimals.
- Run the same timestamp-ordering validation as `orders`.
- Drop `created_at`, `shipped_at`, `delivered_at`, and `returned_at` because
  they duplicate order-level timestamps.
- Export `cleaned_data/order_items.parquet`.

### 4.6 `products`

- Cast `id` and `distribution_center_id` to string.
- Fill missing `name` and `brand` with `"Unknown"`.
- Drop `sku` and `_ingested_at`.
- Round `cost` and `retail_price` to 2 decimals.
- Export `cleaned_data/products.parquet`.

### 4.7 `users`

- Cast `id` to string.
- Build `full_name = first_name + " " + last_name`.
- Drop `longitude`, `latitude`, `_ingested_at`, `first_name`, and `last_name`.
- Move `full_name` to the second column position.
- Export `cleaned_data/users.parquet`.

### 4.8 `customer_activity` (derived)

`notebooks/user_info.ipynb` reads the cleaned `orders` and `users` Parquet
files and derives customer recency:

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

It then merges with `users` on `id = user_id`, drops the duplicated
`user_id`, and exports `cleaned_data/customer_activity.parquet` (79,894 rows).

This table is **not loaded by the Silver loader** (see section 6.5). In the
Gold layer it is replaced by the `gold.vw_customer_activity` view.

### 4.9 `customer_reviews`

A `customer_reviews` table is defined in the Silver DDL, but there is no
cleaning notebook and no `customer_reviews.parquet` in this repository. It is
not produced by the current cleaning workflow.

---

## 5. Validation Before Loading

Validation is performed by `validation/01_schema_validation.ipynb`, which
writes CSV reports to `validation/reports/`.

### 5.1 Schema validation (`schema_report.csv`)

| Table | Total columns | Missing columns | Extra columns | Valid |
|-------|--------------:|-----------------|---------------|:-----:|
| `distribution_centers` | 2 | [] | [] | ✅ |
| `products` | 8 | [] | [] | ✅ |
| `inventory_items` | 12 | [] | `['available']` | ❌ |
| `users` | 12 | [] | [] | ✅ |
| `orders` | 8 | [] | [] | ✅ |
| `order_items` | 7 | [] | [] | ✅ |
| `events` | 14 | [] | [] | ✅ |

`inventory_items` is flagged because the derived `available` column is not in
the expected schema. The column is intentional and is used later by
`gold.fact_inventory`.

### 5.2 Primary key integrity (`primary_key_report.csv`)

All 7 core tables have **0 nulls** and **0 duplicates** on their primary key:

| Table | Primary key | Nulls | Duplicates | Valid |
|-------|-------------|------:|-----------:|:-----:|
| `distribution_centers` | `id` | 0 | 0 | ✅ |
| `products` | `id` | 0 | 0 | ✅ |
| `inventory_items` | `id` | 0 | 0 | ✅ |
| `users` | `id` | 0 | 0 | ✅ |
| `orders` | `order_id` | 0 | 0 | ✅ |
| `order_items` | `id` | 0 | 0 | ✅ |
| `events` | `id` | 0 | 0 | ✅ |

### 5.3 Foreign key integrity (`foreign_key_report.csv`)

All 9 relationships have **0 orphan rows**:

| Relationship | Orphans | Valid |
|--------------|--------:|:-----:|
| `orders.user_id` → `users.id` | 0 | ✅ |
| `order_items.order_id` → `orders.order_id` | 0 | ✅ |
| `order_items.user_id` → `users.id` | 0 | ✅ |
| `order_items.product_id` → `products.id` | 0 | ✅ |
| `order_items.inventory_item_id` → `inventory_items.id` | 0 | ✅ |
| `inventory_items.product_id` → `products.id` | 0 | ✅ |
| `products.distribution_center_id` → `distribution_centers.id` | 0 | ✅ |
| `inventory_items.product_distribution_center_id` → `distribution_centers.id` | 0 | ✅ |
| `events.user_id` → `users.id` | 0 | ✅ |

### 5.4 Documented missing values (`missing_values_report.csv`)

| Table | Column | Missing | Missing % |
|-------|--------|--------:|----------:|
| `orders` | `returned_at` | 112,353 | 89.94% |
| `orders` | `delivered_at` | 81,325 | 65.10% |
| `inventory_items` | `sold_at` | 306,949 | 62.91% |
| `events` | `user_id` | 1,124,065 | 46.43% |
| `orders` | `shipped_at` | 43,671 | 34.96% |

All other reported columns have 0 missing values. These nulls are meaningful:

- `orders.*_at` nulls represent orders that were not yet shipped/delivered/
  returned.
- `inventory_items.sold_at` null means the unit is still available.
- `events.user_id` null means the event came from a guest (`user_type = "guest"`).

---

## 6. Loading into the Silver Layer

### 6.1 Silver schema DDL

The Silver tables are defined in `sql/silver/create/schema.sql`. All
identifier columns are stored as `TEXT`, monetary values as
`DOUBLE PRECISION`, and timestamps as `TIMESTAMPTZ`.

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

The file also defines `customer_activity`, `distribution_centers`, `events`,
`inventory_items`, `order_items`, `products`, `users`, and `customer_reviews`.
`customer_reviews` additionally has a primary key, `NOT NULL` constraints, a
`rating BETWEEN 1 AND 5` check, and indexes on `order_id`, `user_id`, and
`product_id`.

> `sql/silver/create/schema.sql` does not create the schema itself, but the
> Python loader creates it on startup with
> `CREATE SCHEMA IF NOT EXISTS silver`.

### 6.2 Loader configuration

`src/depi_project/etl/silver/load_script.py` defines:

| Constant | Value | Meaning |
|----------|-------|---------|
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

### 6.3 Per-table primary keys

There is no separate watermark table. The loader derives its high-water mark
directly from the target Silver table using the primary key configured in
`TABLES`:

```sql
SELECT MAX(<pk>) FROM silver.<table>;
```

Because the key columns are `TEXT`, this `MAX` is **lexicographic**, not
numeric. See the caveat in section 8.

### 6.4 Incremental load algorithm

For each `(table, pk)` pair in `TABLES`:

1. Look for `cleaned_data/<table>.parquet`.
   - If the file is missing, print `<table>: parquet file not found, skipped`
     and continue.
2. Read the Parquet file into a DataFrame.
3. Drop duplicate primary keys inside the incoming batch
   (`drop_duplicates(subset=pk, keep="last")`).
4. Open a transaction with `engine.begin()`.
5. If `silver.<table>` already exists, read its high-water mark with
   `SELECT MAX(<pk>) FROM silver.<table>`; otherwise treat it as a first run
   (`last_id = None`).
6. Keep only rows where `pk > last_id` (all rows on the first run).
7. If nothing remains, print `<table>: no new rows` and skip the insert.
8. Sort by the primary key and append the rows with
   `DataFrame.to_sql(..., if_exists="append", chunksize=10_000,
   method="multi")`.
9. Print `<table>: loaded <n> rows (after <pk> <last_id>)`.

Each table is loaded in its own transaction, so a failure cannot partially
commit that table. The loader does not catch exceptions, however, so a failure
aborts the remaining tables (already-loaded tables stay committed).

### 6.5 Tables loaded and skipped

The loader only reads the seven tables listed in `TABLES`. Therefore:

- `temp.parquet` (the helper product extract) is ignored.
- `customer_activity.parquet` is ignored; the Gold layer exposes the equivalent
  `gold.vw_customer_activity` view instead.
- `customer_reviews.parquet` is ignored because no such file is produced by the
  cleaning notebooks.

A missing Parquet file is not an error; it is skipped with a message.

### 6.6 Running the loader

```bash
uv run python -m depi_project.etl.silver.load_script
```

Example output for a first run:

```
users: loaded 100,000 rows (after id None)
products: loaded 29,120 rows (after id None)
...
```

Running it again with no new rows should print, per table:

```
users: no new rows
```

If a Parquet file has not been generated yet:

```
distribution_centers: parquet file not found, skipped
```

---

## 7. End-to-End Summary

| Stage | Input | Output | Tooling |
|-------|-------|--------|---------|
| Extract | Bronze tables | Pandas DataFrames | `load_table()` + SQLAlchemy |
| Clean | DataFrames | Cleaned DataFrames | Pandas + `check.py` |
| Export | Cleaned DataFrames | `cleaned_data/*.parquet` | PyArrow |
| Validate | Cleaned Parquet | CSV reports | Validation notebook |
| Load | Cleaned Parquet | `silver.*` tables | `load_script.py` (`TABLES` + `MAX(pk)`) |
| Model | `silver.*` | `gold.*` galaxy schema | `galaxy_schema_etl.sql` |

---

## 8. Known Caveats and Notes

1. **`orders` uses `order_id`, not `id`.** The loader handles this through the
   `TABLES` mapping (`"orders": "order_id"`). Any new table added to the load
   must also be added to `TABLES` with the correct primary key; otherwise it is
   silently ignored.

2. **`customer_activity` is not loaded.** It is not present in `TABLES`, even
   though the Silver DDL defines it. The Gold layer replaces it with
   `gold.vw_customer_activity`.

3. **`customer_reviews` has no data source in this repo.** The DDL exists, but
   no cleaning notebook produces `customer_reviews.parquet`, so it is not
   loaded by the current workflow.

4. **Text primary keys make `MAX(pk)` lexicographic.** Identifier columns are
   cast to strings in the notebooks and stored as `TEXT` in Silver. The loader
   filters with `pk > MAX(pk)`, which compares strings, not numbers. For
   example, `users` has string max `'99999'` but numeric max `100000`, so a
   future row with `id = '100000'` would not be greater than `'99999'` and
   could be skipped. This does not affect the current static snapshot (the
   first run loads everything), but it is a correctness risk for future
   incremental runs. A numeric cast or zero-padded IDs would fix it.

5. **Invalid timestamp orderings are logged, not removed.** The `orders` and
   `order_items` notebooks count rows where `created_at > shipped_at`,
   `shipped_at > delivered_at`, or `delivered_at > returned_at`, but they do
   not drop or repair them. Downstream Gold logic uses `COALESCE` to map
   missing timestamps to the `-1` ("Unknown") date key.

6. **Missing values are intentional.** `returned_at`, `delivered_at`,
   `shipped_at`, `sold_at`, and `events.user_id` are null for valid business
   reasons and are handled downstream rather than imputed.

---

## 9. Related Tools and Components

This document focuses on the data, cleaning, and Silver layer. The repository
also contains the following components; each is documented in more depth in
[`README.md`](../README.md) and [`docs/PROJECT_GUIDE.md`](PROJECT_GUIDE.md).

### 9.1 Orchestration — Apache Airflow

| Item | Location | Purpose |
|------|----------|---------|
| DAG | `airflow/dags/depi_etl_dag.py` | `depi_notebooks_to_silver`, 11 tasks, daily at 02:00 Africa/Cairo |
| Notebook execution | same DAG | Runs seven cleaning notebooks with **Papermill** |
| Parquet gate | `check_parquet()` | Fails if any expected Parquet file is missing or empty |
| Silver task | `load_silver()` | Calls `depi_project.etl.silver.load_script.main()` |
| Kafka tasks | `send_to_kafka()` / `read_from_kafka()` | Producer → topic → consumer chain |
| Image | `airflow/Dockerfile` | Airflow 2.10.5 with pinned Pandas/PyArrow and `kafka-python-ng` |
| Stack | `airflow/docker-compose.yaml` | Airflow (LocalExecutor), metadata Postgres 13, Kafka 3.9.0 |
| Env override | `docs/airflow-compose.override.example.yml` | Forwards root `.env` into Airflow services |

### 9.2 Event streaming — Apache Kafka

| Item | Location | Purpose |
|------|----------|---------|
| Shared config | `src/depi_project/streaming/common.py` | Topic `thelook.events`, bootstrap, batch size, `stream.state` |
| Producer | `src/depi_project/streaming/producer.py` | Publishes up to 1,000 new `silver.events` rows per run |
| Consumer | `src/depi_project/streaming/consumer.py` | Aggregates events into `gold.fact_stream_events_hourly` |
| Rebuild consumer | `src/depi_project/streaming/rebuild_consumer.py` | Replays with a separate `consumer_rebuild` offset |
| State | `stream.state` | Cursors/offsets for producer and consumers |
| Client | `kafka-python-ng` | Installed in the Airflow image; not declared in `pyproject.toml` |

> The consumer upserts into `gold.fact_stream_events_hourly` (created by
> `sql/gold/galaxy_schema_etl.sql`) and requires `gold.dim_date` and
> `gold.dim_event_profile`, so build Gold before running it. `rebuild_consumer.py`
> replays from the beginning with its own group and offset; use it only against
> an empty aggregate table, and delete the `consumer_rebuild` row from
> `stream.state` before replaying again. A Gold rebuild recreates the aggregate
> empty but leaves `stream.state` intact, so reset the consumer offset to refill it.

### 9.3 Analytics engineering — dbt

| Item | Location | Purpose |
|------|----------|---------|
| Project | `depi_dbt/depi_analytics_new/dbt_project.yml` | Project `depi_analytics_new`, all models materialized as views |
| Models | `depi_dbt/depi_analytics_new/models/*.sql` | 10 views: monthly sales, customer segments, category/brand/product performance, inventory, location, orders, age-group revenue, customer activity |
| Profile example | `docs/dbt-profiles.example.yml` | Postgres profile targeting the `gold` schema |
| Commands | `dbt parse`, `dbt run` | Parse without a DB in CI; run against PostgreSQL locally |

### 9.4 Business intelligence — Power BI

| Item | Location | Purpose |
|------|----------|---------|
| Report template | `powerbi/customer_churn_depi.pbit` | Three-page report: sales overview, customer churn, website funnel |
| Documentation | `powerbi/Customer_Churn_PowerBI_Documentation.docx` | Report pages, DAX measures, and data model notes |
| Diagram | `docs/images/powerbi_report_map.svg` | Visual map of the report |

### 9.5 Machine learning — churn benchmark

| Item | Location | Purpose |
|------|----------|---------|
| Notebook | `notebooks/customer_churn_prediction.ipynb` | Leakage-safe feature extraction from Gold, 4-model benchmark, threshold tuning |
| Model artifact | `models/churn_model.joblib` | Trained model output (untracked artifact) |
| Reports | `reports/*.png` | EDA, ROC/PR curves, confusion matrices, feature importance |

### 9.6 Testing and CI

| Item | Location | Purpose |
|------|----------|---------|
| Unit tests | `tests/` | 81 pytest tests: cleaning, connection, Bronze loader, Silver loader, Gold loader, Streamlit services/pages |
| Fixtures | `tests/conftest.py` | Shared test setup (no live database required for the ETL/cleaning suite) |
| CI workflow | `.github/workflows/ci.yml` | Three jobs: `pytest`, `dbt parse`, Airflow `DagBag` import check |

### 9.7 Other project assets

| Item | Location | Purpose |
|------|----------|---------|
| Project guide | `docs/PROJECT_GUIDE.md` | Plain-English walkthrough of the whole warehouse |
| Diagrams | `docs/images/*.svg`, `sql/gold/galaxy_schema.svg` | Architecture, medallion, quality, lineage, galaxy schema |
| Validation | `validation/01_schema_validation.ipynb` | Generates the CSV reports summarized in section 5 |
| Gold model | `sql/gold/galaxy_schema_etl.sql` | 3 fact tables + 6 dimensions + `vw_customer_activity` + `fact_stream_events_hourly` |
| Gold → ML loader | `src/depi_project/etl/gold/loader.py` | Rebuilds ML datasets from Gold tables/views |
| Streamlit platform | `streamlit_app/` | Six-page analytics & ML app over Gold |
| Profit model exporter | `scripts/export_profit_models.py` | Exports unpersisted profit models for Streamlit inference |
| Package manager | `uv` + `pyproject.toml` / `uv.lock` | Reproducible Python 3.13 environment |

> `gui/` and `src/depi_project/ml/` currently contain only compiled
> `__pycache__/*.pyc` files, with no tracked source. They are not documented
> here because there is no source to describe. `scripts/export_profit_models.py`
> is tracked source and is covered above.
