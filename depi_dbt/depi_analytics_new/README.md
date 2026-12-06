# depi_analytics_new

dbt project that publishes the analytics layer for the DEPI warehouse. It
contains ten models, all materialized as **views** in the `gold` schema, built
on top of the galaxy schema created by `sql/gold/galaxy_schema_etl.sql`.

The project does not re-clean data and does not create tables. It exposes
business-ready views for Power BI and ad-hoc analysis.

## Layout

```text
depi_analytics_new/
├── dbt_project.yml          # project name, profile, +materialized: view
├── models/
│   ├── vw_monthly_sales.sql
│   ├── vw_orders.sql
│   ├── vw_customer_activity.sql
│   ├── vw_customer_segments.sql
│   ├── vw_age_group_revenue.sql
│   ├── vw_product_performance.sql
│   ├── vw_category_performance.sql
│   ├── vw_brand_performance.sql
│   ├── vw_inventory_status.sql
│   └── vw_sales_by_location.sql
└── README.md
```

## Models

| Model | One row = | What it answers |
|:--|:--|:--|
| `vw_monthly_sales` | Year + month | Revenue, profit, margin, orders, customers, AOV per month |
| `vw_orders` | One order | Order lifecycle dates, items, revenue, profit, margin, ship/deliver days |
| `vw_customer_activity` | One customer | First/last order date, days since last order, active flag |
| `vw_customer_segments` | One customer | Orders, items, revenue, profit, activity, and a `segment` label (New, Returning, Loyal, Churned) |
| `vw_age_group_revenue` | One age group | Customers, orders, items, revenue, profit, and share of total revenue |
| `vw_product_performance` | One product | Items sold, revenue, profit, margin, returns, return rate |
| `vw_category_performance` | One department + category | Items sold, revenue, profit, margin, return rate |
| `vw_brand_performance` | One brand | Products, orders, revenue, cost, profit, margin |
| `vw_inventory_status` | One distribution center + department + category | Items, sold/in-stock counts, sold %, in-stock cost |
| `vw_sales_by_location` | One country + state + city | Customers, orders, revenue, profit |

Dependencies:

- `vw_age_group_revenue` refs `vw_customer_segments` and `vw_orders`.
- `vw_customer_segments` refs `vw_customer_activity`.
- The remaining models read `gold.fact_*` and `gold.dim_*` directly.

## Prerequisites

1. The Gold tables exist. Run the Gold SQL from the repository root first:

   ```bash
   psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
        -f sql/gold/galaxy_schema_etl.sql
   ```

2. `dbt-postgres` is installed. It is not part of the `uv` project dependencies:

   ```bash
   uv pip install dbt-postgres
   ```

3. A profile named `depi_analytics_new` is available. Copy the example from
   `docs/dbt-profiles.example.yml` to `~/.dbt/profiles.yml` (or pass
   `--profiles-dir`). The profile targets the `gold` schema and reads the same
   `DB_*` environment variables as the rest of the project:

   ```bash
   set -a && source .env && set +a
   ```

## Commands

Run from this directory:

```bash
dbt debug        # check the connection and profile
dbt parse        # validate the project without a database (used in CI)
dbt run          # create/replace the ten views in gold
dbt docs generate
dbt docs serve
```

`dbt test` currently passes with no tests because the project does not define
schema tests or a `sources.yml` yet. Adding those is a roadmap item.

## Notes

- All models are views (`+materialized: view` in `dbt_project.yml`). A `dbt run`
  replaces the views; it does not rebuild the Gold tables.
- `vw_customer_activity` is also defined by the Gold SQL. Running dbt replaces
  that view with the same definition.
- `vw_customer_activity` uses a fixed reference date (`2022-06-08`) to match the
  source snapshot. Replace it with `CURRENT_DATE` if the warehouse is refreshed.
- dbt is not executed by the Airflow DAG. Run it after the Gold rebuild.
