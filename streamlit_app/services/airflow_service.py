"""Pipeline observability service: Airflow API/logs, dbt metadata, Parquet staging, and DB health."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
from typing import Any
from urllib.error import URLError
from urllib.request import Request, urlopen

import pandas as pd
import streamlit as st

from streamlit_app.services.database import check_db_health, run_query, run_scalar

PROJECT_ROOT = Path(__file__).resolve().parents[2]
AIRFLOW_LOGS_DIR = PROJECT_ROOT / "airflow" / "logs" / "dag_id=depi_notebooks_to_silver"
DBT_RUN_RESULTS_PATH = (
    PROJECT_ROOT / "depi_dbt" / "depi_analytics_new" / "target" / "run_results.json"
)
PARQUET_DIR = PROJECT_ROOT / "cleaned_data"
VALIDATION_REPORTS_DIR = PROJECT_ROOT / "validation" / "reports"

AIRFLOW_BASE_URL = os.getenv("AIRFLOW_API_URL", "http://localhost:8080")
DAG_ID = "depi_notebooks_to_silver"

_LOG_STATUS_RE = re.compile(
    r"Marking task as (\w+)\.\s+dag_id=([^,]+),\s+task_id=([^,]+),\s+run_id=([^,]+).*?"
    r"start_date=([^,\s]+),\s+end_date=([^,\s]+)"
)


def check_airflow_api_status() -> dict[str, Any]:
    """Probe the local Airflow REST API /health endpoint without blocking."""
    health_url = f"{AIRFLOW_BASE_URL.rstrip('/')}/health"
    try:
        req = Request(health_url, headers={"Accept": "application/json"})
        with urlopen(req, timeout=1.5) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        return {
            "api_available": True,
            "url": AIRFLOW_BASE_URL,
            "health": payload,
            "error": None,
        }
    except (URLError, TimeoutError, OSError, ValueError) as exc:
        return {
            "api_available": False,
            "url": AIRFLOW_BASE_URL,
            "health": None,
            "error": str(exc),
        }


@st.cache_data(ttl=120, show_spinner=False)
def parse_airflow_local_logs() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Parse historical Airflow DAG runs and task attempt logs from airflow/logs."""
    if not AIRFLOW_LOGS_DIR.exists():
        return pd.DataFrame(), pd.DataFrame()

    run_rows: list[dict[str, Any]] = []
    task_rows: list[dict[str, Any]] = []

    for run_dir in sorted(AIRFLOW_LOGS_DIR.glob("run_id=*"), reverse=True):
        run_id = run_dir.name.replace("run_id=", "", 1)
        run_type = "manual" if run_id.startswith("manual__") else "scheduled"
        run_ts = run_id.split("__", 1)[1] if "__" in run_id else run_id

        tasks_total = 0
        tasks_success = 0
        tasks_failed = 0
        tasks_other = 0
        latest_end: str | None = None

        for task_dir in sorted(run_dir.glob("task_id=*")):
            task_id = task_dir.name.replace("task_id=", "", 1)
            attempts = sorted(task_dir.glob("attempt=*.log"))
            if not attempts:
                continue
            latest_attempt = attempts[-1]
            tasks_total += 1
            status = "UNKNOWN"
            start_dt = ""
            end_dt = ""
            try:
                content = latest_attempt.read_text(errors="replace")
                matches = _LOG_STATUS_RE.findall(content)
                if matches:
                    st_val, _, _, _, s_dt, e_dt = matches[-1]
                    status = st_val.upper()
                    start_dt = s_dt
                    end_dt = e_dt
                    if latest_end is None or e_dt > latest_end:
                        latest_end = e_dt
            except OSError:
                status = "READ_ERROR"

            if status == "SUCCESS":
                tasks_success += 1
            elif status == "FAILED":
                tasks_failed += 1
            else:
                tasks_other += 1

            task_rows.append(
                {
                    "run_id": run_id,
                    "task_id": task_id,
                    "attempt": latest_attempt.stem,
                    "status": status,
                    "start_date": start_dt or "—",
                    "end_date": end_dt or "—",
                }
            )

        if tasks_total == 0:
            run_status = "NO_LOGS"
        elif tasks_failed > 0:
            run_status = "FAILED"
        elif tasks_success == tasks_total:
            run_status = "SUCCESS"
        else:
            run_status = "PARTIAL"

        run_rows.append(
            {
                "run_id": run_id,
                "trigger_type": run_type,
                "execution_timestamp": run_ts,
                "observed_status": run_status,
                "tasks_logged": tasks_total,
                "tasks_success": tasks_success,
                "tasks_failed": tasks_failed,
                "last_task_end": latest_end or "—",
            }
        )

    return pd.DataFrame(run_rows), pd.DataFrame(task_rows)


@st.cache_data(ttl=120, show_spinner=False)
def get_dbt_run_metadata() -> dict[str, Any]:
    """Read last recorded dbt run results from target/run_results.json."""
    if not DBT_RUN_RESULTS_PATH.exists():
        return {"available": False, "generated_at": None, "results": pd.DataFrame()}

    payload = json.loads(DBT_RUN_RESULTS_PATH.read_text())
    meta = payload.get("metadata", {})
    rows = []
    for res in payload.get("results", []):
        uid = res.get("unique_id", "")
        rows.append(
            {
                "model": uid.split(".")[-1] if uid else uid,
                "status": res.get("status", "unknown"),
                "execution_time_sec": round(float(res.get("execution_time", 0.0)), 4),
            }
        )
    return {
        "available": True,
        "generated_at": meta.get("generated_at"),
        "dbt_version": meta.get("dbt_version"),
        "results": pd.DataFrame(rows),
    }


@st.cache_data(ttl=120, show_spinner=False)
def get_parquet_staging_inventory() -> pd.DataFrame:
    """Inspect cleaned_data/*.parquet staging files on disk."""
    if not PARQUET_DIR.exists():
        return pd.DataFrame()
    rows = []
    for f in sorted(PARQUET_DIR.glob("*.parquet")):
        stat = f.stat()
        mtime = datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc)
        rows.append(
            {
                "file_name": f.name,
                "size_mb": round(stat.st_size / (1024 * 1024), 2),
                "modified_utc": mtime.strftime("%Y-%m-%d %H:%M:%S UTC"),
            }
        )
    return pd.DataFrame(rows)


@st.cache_data(ttl=180, show_spinner=False)
def get_warehouse_inventory_and_freshness() -> dict[str, Any]:
    """Inspect live PostgreSQL schemas, object counts, freshness, and stream cursors."""
    health = check_db_health()
    if not health["connected"]:
        return {"health": health}

    schemas = run_query(
        """
        SELECT schema_name
        FROM information_schema.schemata
        WHERE schema_name NOT LIKE 'pg_%' AND schema_name <> 'information_schema'
        ORDER BY schema_name
        """
    )["schema_name"].tolist()

    objs = run_query(
        """
        SELECT table_schema, table_name, table_type
        FROM information_schema.tables
        WHERE table_schema IN ('bronze', 'silver', 'gold', 'stream')
        ORDER BY table_schema, table_type, table_name
        """
    )

    counts = []
    for rec in objs.itertuples():
        sch = str(rec.table_schema)
        tbl = str(rec.table_name)
        cnt = int(run_scalar(f'SELECT COUNT(*) FROM "{sch}"."{tbl}"') or 0)
        counts.append(
            {
                "schema": sch,
                "object_name": tbl,
                "object_type": "Table" if rec.table_type == "BASE TABLE" else "View",
                "row_count": cnt,
            }
        )

    freshness = run_query(
        """
        SELECT
            (SELECT MAX(dd.full_date)::text FROM gold.fact_sales fs JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key WHERE fs.order_date_key <> -1) AS max_order_date,
            (SELECT MAX(event_ts)::text FROM gold.fact_events) AS max_event_ts,
            (SELECT MAX(created_at)::text FROM silver.orders) AS max_silver_order_ts,
            (SELECT MAX(created_at)::text FROM bronze.orders) AS max_bronze_order_ts
        """
    ).iloc[0].to_dict()

    stream_state = run_query(
        """
        SELECT name, last_created_at, last_id, last_offset
        FROM stream.state
        ORDER BY name
        """
    )

    return {
        "health": health,
        "schemas": schemas,
        "inventory": pd.DataFrame(counts),
        "freshness": freshness,
        "stream_state": stream_state,
    }
