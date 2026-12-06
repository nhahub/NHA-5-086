"""Read-only PostgreSQL database service reusing depi_project.dbconnection."""

from __future__ import annotations

from pathlib import Path
import sys
import time
from typing import Any

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from depi_project.dbconnection.connection import get_engine  # noqa: E402


class DatabaseQueryError(RuntimeError):
    """Raised when a read-only database query fails."""


def get_db_engine() -> Engine:
    """Return the shared cached SQLAlchemy engine."""
    return get_engine()


def check_db_health() -> dict[str, Any]:
    """Check PostgreSQL connectivity and measure round-trip latency."""
    start = time.perf_counter()
    try:
        engine = get_db_engine()
        with engine.connect() as conn:
            row = conn.execute(
                text("SELECT current_database(), current_user, version()")
            ).fetchone()
        latency_ms = (time.perf_counter() - start) * 1000.0
        return {
            "connected": True,
            "latency_ms": round(latency_ms, 2),
            "database": row[0] if row else "unknown",
            "user": row[1] if row else "unknown",
            "version": (row[2].split(",")[0] if row and row[2] else "PostgreSQL"),
            "error": None,
        }
    except Exception as exc:
        latency_ms = (time.perf_counter() - start) * 1000.0
        return {
            "connected": False,
            "latency_ms": round(latency_ms, 2),
            "database": None,
            "user": None,
            "version": None,
            "error": str(exc),
        }


def run_query(sql: str, params: dict[str, Any] | None = None) -> pd.DataFrame:
    """Execute a read-only parameterized SQL query and return a DataFrame."""
    try:
        engine = get_db_engine()
        with engine.connect() as conn:
            return pd.read_sql(text(sql), conn, params=params or {})
    except SQLAlchemyError as exc:
        raise DatabaseQueryError(f"PostgreSQL query failed: {exc}") from exc
    except Exception as exc:
        raise DatabaseQueryError(f"Unexpected database error: {exc}") from exc


def run_scalar(sql: str, params: dict[str, Any] | None = None) -> Any:
    """Execute a read-only parameterized SQL query and return a single scalar."""
    try:
        engine = get_db_engine()
        with engine.connect() as conn:
            return conn.execute(text(sql), params or {}).scalar()
    except SQLAlchemyError as exc:
        raise DatabaseQueryError(f"PostgreSQL scalar query failed: {exc}") from exc
    except Exception as exc:
        raise DatabaseQueryError(f"Unexpected database error: {exc}") from exc
