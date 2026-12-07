"""Read-only metadata and diagnostics for DataForge observability pages."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sqlite3

import pandas as pd
import streamlit as st

from streamlit_app.services.database import run_query

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_MODELS_DIR = PROJECT_ROOT / "depi_dbt" / "depi_analytics_new" / "models"
ML_REPORT_DIR = PROJECT_ROOT / "reports" / "ml_predictions"
CHURN_METADATA = PROJECT_ROOT / "models" / "exported" / "churn_model_metadata.json"
PROFIT_METADATA = PROJECT_ROOT / "models" / "exported" / "profit_models_metadata.json"
MLFLOW_DB = PROJECT_ROOT / "models" / "mlflow.db"
SILVER_GOLD_EDGES = [
    ("silver.users", "gold.dim_date"), ("silver.orders", "gold.dim_date"),
    ("silver.inventory_items", "gold.dim_date"), ("silver.events", "gold.dim_date"),
    ("silver.users", "gold.dim_location"), ("silver.events", "gold.dim_location"),
    ("silver.users", "gold.dim_user"), ("gold.dim_date", "gold.dim_user"), ("gold.dim_location", "gold.dim_user"),
    ("silver.products", "gold.dim_product"),
    ("silver.distribution_centers", "gold.dim_distribution_center"),
    ("silver.events", "gold.dim_event_profile"),
    ("silver.orders", "gold.fact_sales"), ("silver.order_items", "gold.fact_sales"),
    ("silver.products", "gold.fact_sales"), ("silver.users", "gold.fact_sales"),
    ("silver.inventory_items", "gold.fact_inventory"), ("silver.products", "gold.fact_inventory"),
    ("silver.distribution_centers", "gold.fact_inventory"),
    ("silver.events", "gold.fact_events"), ("silver.users", "gold.fact_events"),
    ("silver.products", "gold.fact_events"), ("gold.dim_date", "gold.fact_events"),
    ("gold.dim_location", "gold.fact_events"), ("gold.dim_event_profile", "gold.fact_events"),
]


@st.cache_data(ttl=300, show_spinner=False)
def get_layer_catalog() -> dict[str, pd.DataFrame]:
    """Return live table/view, column, and declared-constraint metadata."""
    objects = run_query(
        """
        SELECT n.nspname AS schema_name, c.relname AS object_name,
               CASE c.relkind WHEN 'r' THEN 'Table' WHEN 'p' THEN 'Partitioned table'
                    WHEN 'v' THEN 'View' WHEN 'm' THEN 'Materialized view' END AS object_type,
               GREATEST(c.reltuples, 0)::bigint AS estimated_rows,
               pg_total_relation_size(c.oid)::bigint AS total_bytes
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname IN ('bronze', 'silver', 'gold')
          AND c.relkind IN ('r', 'p', 'v', 'm')
        ORDER BY n.nspname, c.relname
        """
    )
    columns = run_query(
        """
        SELECT table_schema AS schema_name, table_name AS object_name,
               column_name, data_type, is_nullable
        FROM information_schema.columns
        WHERE table_schema IN ('bronze', 'silver', 'gold')
        ORDER BY table_schema, table_name, ordinal_position
        """
    )
    constraints = run_query(
        """
        SELECT ns.nspname AS schema_name, rel.relname AS object_name,
               con.conname AS constraint_name,
               CASE con.contype WHEN 'p' THEN 'PRIMARY KEY' WHEN 'u' THEN 'UNIQUE'
                    WHEN 'f' THEN 'FOREIGN KEY' END AS constraint_type,
               con.convalidated AS validated,
               ARRAY(SELECT att.attname
                     FROM unnest(con.conkey) WITH ORDINALITY AS key(attnum, ord)
                     JOIN pg_attribute att ON att.attrelid = rel.oid AND att.attnum = key.attnum
                     ORDER BY key.ord) AS columns,
               refns.nspname AS ref_schema, refrel.relname AS ref_table,
               ARRAY(SELECT att.attname
                     FROM unnest(con.confkey) WITH ORDINALITY AS key(attnum, ord)
                     JOIN pg_attribute att ON att.attrelid = refrel.oid AND att.attnum = key.attnum
                     ORDER BY key.ord) AS ref_columns
        FROM pg_constraint con
        JOIN pg_class rel ON rel.oid = con.conrelid
        JOIN pg_namespace ns ON ns.oid = rel.relnamespace
        LEFT JOIN pg_class refrel ON refrel.oid = con.confrelid
        LEFT JOIN pg_namespace refns ON refns.oid = refrel.relnamespace
        WHERE ns.nspname IN ('bronze', 'silver', 'gold')
          AND con.contype IN ('p', 'u', 'f')
        ORDER BY ns.nspname, rel.relname, con.contype, con.conname
        """
    )
    return {"objects": objects, "columns": columns, "constraints": constraints}


def _quote_identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


@st.cache_data(ttl=300, show_spinner=False)
def scan_table_quality(schema_name: str, object_name: str) -> dict:
    """Run exact count and NULL diagnostics for one catalog-verified base table."""
    catalog = get_layer_catalog()
    objects = catalog["objects"]
    known = objects[
        (objects["schema_name"] == schema_name)
        & (objects["object_name"] == object_name)
        & (objects["object_type"].isin(["Table", "Partitioned table"]))
    ]
    if known.empty or schema_name not in {"silver", "gold"}:
        raise ValueError("Choose an existing Silver or Gold base table.")

    cols = catalog["columns"]
    cols = cols[(cols["schema_name"] == schema_name) & (cols["object_name"] == object_name)]
    if cols.empty:
        raise ValueError("Column metadata is unavailable for this table.")

    schema_sql = _quote_identifier(schema_name)
    table_sql = _quote_identifier(object_name)
    null_exprs = [
        f"COUNT(*) FILTER (WHERE { _quote_identifier(str(row.column_name)) } IS NULL) "
        f"AS {_quote_identifier('null_' + str(i))}"
        for i, row in enumerate(cols.itertuples())
    ]
    counts = run_query(
        f"SELECT COUNT(*)::bigint AS total_rows, {', '.join(null_exprs)} "
        f"FROM {schema_sql}.{table_sql}"
    ).iloc[0]

    constraints = catalog["constraints"]
    constraints = constraints[
        (constraints["schema_name"] == schema_name)
        & (constraints["object_name"] == object_name)
    ]
    checks: list[dict] = []
    pk = constraints[constraints["constraint_type"] == "PRIMARY KEY"]
    if pk.empty:
        checks.append({"check": "Primary key uniqueness", "status": "WARNING", "details": "No primary key is declared; uniqueness cannot be verified from schema metadata."})
    else:
        for row in pk.itertuples():
            checks.append({"check": f"Primary key uniqueness ({', '.join(row.columns)})", "status": "PASS" if row.validated else "WARNING", "details": "Enforced by a validated PostgreSQL primary-key constraint." if row.validated else "Constraint exists but is not validated."})

    for row in constraints[constraints["constraint_type"].isin(["UNIQUE", "FOREIGN KEY"])].itertuples():
        status = "PASS" if row.validated else "WARNING"
        if row.constraint_type == "UNIQUE":
            details = "Enforced by a validated PostgreSQL unique constraint."
        else:
            details = (
                f"Validated relationship to {row.ref_schema}.{row.ref_table}"
                f" ({', '.join(row.ref_columns)}); PostgreSQL prevents orphan rows."
            )
        if not row.validated:
            details = "Constraint is not validated; orphan/uniqueness status is unknown."
        checks.append({"check": f"{row.constraint_type} ({', '.join(row.columns)})", "status": status, "details": details})

    pk_present = not pk.empty and bool(pk.iloc[0]["validated"])
    if pk_present:
        checks.append({"check": "Duplicate full records", "status": "PASS", "details": "A validated primary key guarantees identical full rows cannot coexist."})
    else:
        all_cols = ", ".join(_quote_identifier(str(c)) for c in cols["column_name"])
        duplicate = run_query(
            f"SELECT EXISTS (SELECT 1 FROM {schema_sql}.{table_sql} "
            f"GROUP BY {all_cols} HAVING COUNT(*) > 1 LIMIT 1) AS found"
        ).iloc[0]["found"]
        checks.append({"check": "Duplicate full records", "status": "FAIL" if duplicate else "PASS", "details": "Exact duplicate rows found." if duplicate else "No exact duplicate rows found."})

    null_rows = []
    for i, row in enumerate(cols.itertuples()):
        null_count = int(counts[f"null_{i}"] or 0)
        if null_count:
            required = str(row.is_nullable).upper() == "NO"
            null_rows.append({
                "column": row.column_name,
                "nullable": not required,
                "null_records": null_count,
                "status": "FAIL" if required else "WARNING",
                "meaning": "Schema requires a value." if required else "NULL is allowed by the schema; review as a data-quality signal.",
            })
            if required:
                checks.append({"check": f"Required values ({row.column_name})", "status": "FAIL", "details": f"{null_count:,} NULL value(s) found in a NOT NULL column."})
    required_cols_with_no_null = [r for r in cols.itertuples() if str(r.is_nullable).upper() == "NO" and int(counts[f"null_{list(cols.itertuples()).index(r)}"] or 0) == 0]
    checks.extend({"check": f"Required values ({r.column_name})", "status": "PASS", "details": "No NULL values found in this NOT NULL column."} for r in required_cols_with_no_null)

    score_checks = [c for c in checks if c["status"] in {"PASS", "FAIL"}]
    score = round(100 * sum(c["status"] == "PASS" for c in score_checks) / len(score_checks)) if score_checks else None
    failed = sum(c["status"] == "FAIL" for c in checks)
    warnings = sum(c["status"] == "WARNING" for c in checks) + sum(r["status"] == "WARNING" for r in null_rows)
    result_status = "FAIL" if failed else "WARNING" if warnings else "PASS"
    return {
        "total_rows": int(counts["total_rows"]),
        "checks": pd.DataFrame(checks),
        "nulls": pd.DataFrame(null_rows, columns=["column", "nullable", "null_records", "status", "meaning"]),
        "score": score,
        "status": result_status,
        "failed": failed,
        "warnings": warnings,
    }


def _task_freshness(tasks: pd.DataFrame, task_id: str, now: datetime) -> dict:
    if tasks.empty or "task_id" not in tasks:
        return {"timestamp": None, "status": "Unknown", "age": "Unknown", "source": f"Airflow task `{task_id}` logs unavailable"}
    subset = tasks[tasks["task_id"] == task_id].copy()
    subset["_end"] = pd.to_datetime(subset["end_date"], utc=True, errors="coerce")
    subset = subset.dropna(subset=["_end"]).sort_values("_end")
    if subset.empty:
        return {"timestamp": None, "status": "Unknown", "age": "Unknown", "source": f"Airflow task `{task_id}` logs unavailable"}
    latest = subset.iloc[-1]
    successful = subset[subset["status"] == "SUCCESS"]
    last_success = successful.iloc[-1]["_end"] if not successful.empty else None
    if last_success is None:
        return {"timestamp": None, "status": "Unknown", "age": "Unknown", "source": f"No successful `{task_id}` task is recorded"}
    age_delta = now - last_success.to_pydatetime()
    age_hours = max(0, age_delta.total_seconds() / 3600)
    age = f"{int(age_hours // 24)}d {int(age_hours % 24)}h" if age_hours >= 24 else f"{int(age_hours)}h"
    stale = age_hours > 36 or latest["status"] != "SUCCESS"
    source = f"Airflow `{task_id}` task completion (pipeline-stage proxy)"
    if latest["status"] != "SUCCESS":
        source += f"; latest attempt: {latest['status']}"
    return {"timestamp": last_success.to_pydatetime(), "status": "Stale" if stale else "Fresh", "age": age, "source": source}


@st.cache_data(ttl=120, show_spinner=False)
def get_data_freshness(tasks: pd.DataFrame) -> pd.DataFrame:
    """Map verified Airflow task completion proxies onto live layer objects."""
    catalog = get_layer_catalog()["objects"]
    now = datetime.now(timezone.utc)
    proxies = {"silver": "load_silver", "gold": "gold"}
    if catalog.empty:
        return pd.DataFrame()
    rows = []
    for row in catalog.itertuples():
        if row.object_type in {"Table", "Partitioned table"} and row.schema_name == "bronze":
            info = {"timestamp": None, "status": "Unknown", "age": "Unknown", "source": "No reliable Bronze ingestion timestamp is recorded."}
        elif row.schema_name == "gold" and row.object_type == "View":
            info = _task_freshness(tasks, "dbt_run", now)
        elif row.schema_name in proxies:
            info = _task_freshness(tasks, proxies[row.schema_name], now)
        else:
            info = {"timestamp": None, "status": "Unknown", "age": "Unknown", "source": "No reliable table-update timestamp is available."}
        rows.append({
            "schema": row.schema_name,
            "object": f"{row.schema_name}.{row.object_name}",
            "type": row.object_type,
            "last_successful_stage": info["timestamp"].strftime("%Y-%m-%d %H:%M UTC") if info["timestamp"] else "Unknown",
            "elapsed": info["age"],
            "status": info["status"],
            "timestamp_source": info["source"],
        })
    return pd.DataFrame(rows)


@st.cache_data(ttl=300, show_spinner=False)
def get_lineage_metadata() -> dict:
    """Extract actual dbt ref/source dependencies and project table inventories."""
    model_files = sorted(DBT_MODELS_DIR.glob("*.sql"))
    models: dict[str, dict] = {}
    ref_pattern = re.compile(r"\{\{\s*ref\(\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}")
    source_pattern = re.compile(r"\{\{\s*source\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}")
    for path in model_files:
        sql = path.read_text(encoding="utf-8")
        models[path.stem] = {
            "refs": sorted(set(ref_pattern.findall(sql))),
            "sources": sorted(set(source_pattern.findall(sql))),
        }
    silver_source = PROJECT_ROOT / "src" / "depi_project" / "etl" / "silver" / "load_script.py"
    silver_text = silver_source.read_text(encoding="utf-8")
    silver_names = re.findall(r'^\s*"([a-z_]+)"\s*:\s*"[a-z_]+",\s*$', silver_text, re.MULTILINE)
    dag_text = (PROJECT_ROOT / "airflow" / "dags" / "depi_etl_dag.py").read_text(encoding="utf-8")
    notebook_match = re.search(r"NOTEBOOKS\s*=\s*\[(.*?)\]", dag_text, re.DOTALL)
    notebooks = re.findall(r"['\"]([a-z_]+)['\"]", notebook_match.group(1)) if notebook_match else []
    return {"models": models, "silver_tables": silver_names, "notebooks": notebooks}


@st.cache_data(ttl=300, show_spinner=False)
def get_model_tracker_data() -> dict:
    """Load saved evaluation metadata and prediction-output summaries only."""
    churn = json.loads(CHURN_METADATA.read_text(encoding="utf-8")) if CHURN_METADATA.exists() else None
    profit = json.loads(PROFIT_METADATA.read_text(encoding="utf-8")) if PROFIT_METADATA.exists() else None
    summary_path = ML_REPORT_DIR / "latest_ml_summary.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8")) if summary_path.exists() else None

    revenue_metrics = {}
    if MLFLOW_DB.exists():
        uri = f"file:{MLFLOW_DB.as_posix()}?mode=ro"
        with sqlite3.connect(uri, uri=True) as conn:
            for name, run_id in (("lr_revenue", "3531271e21714bafb13fda5c76a950aa"), ("rf_revenue", "386630a926d34f249739e54a8a00105d")):
                rows = conn.execute("SELECT key, value FROM metrics WHERE run_uuid = ?", (run_id,)).fetchall()
                if rows:
                    revenue_metrics[name] = {key: float(value) for key, value in rows}
    output_files = []
    for filename in ("churn_predictions.parquet", "forecast_backtest.parquet", "segmentation_predictions.parquet"):
        path = ML_REPORT_DIR / filename
        if path.exists():
            output_files.append({"artifact": filename, "modified_utc": datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).strftime("%Y-%m-%d %H:%M UTC"), "bytes": path.stat().st_size})
    return {"churn": churn, "profit": profit, "summary": summary, "revenue": revenue_metrics, "outputs": pd.DataFrame(output_files)}
