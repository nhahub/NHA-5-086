"""Gold Schema Data Loader for Machine Learning
============================================

Loads ML input datasets directly from PostgreSQL ``gold`` schema tables and
views while preserving the DataFrame columns and types expected by existing
ML pipelines. Reuses :func:`depi_project.dbconnection.get_engine`.
"""

from collections.abc import Iterable

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import InterfaceError, OperationalError, ProgrammingError, SQLAlchemyError

from depi_project.dbconnection import get_engine


class GoldDataLoadError(RuntimeError):
    """Raised when loading data from the PostgreSQL gold schema fails."""


_USERS_SQL = """
SELECT
    du.user_id              AS id,
    du.full_name,
    du.age::BIGINT          AS age,
    du.gender,
    du.acquisition_source   AS traffic_source,
    dd.full_date            AS created_at
FROM gold.dim_user du
LEFT JOIN gold.dim_date dd
  ON dd.date_key = du.created_date_key
WHERE du.user_key <> -1
"""

_ORDERS_SQL = """
SELECT
    order_id,
    user_id,
    status,
    order_date      AS created_at,
    returned_date   AS returned_at,
    shipped_date    AS shipped_at,
    delivered_date  AS delivered_at,
    items           AS num_of_item
FROM gold.vw_orders
"""

_ORDER_ITEMS_SQL = """
SELECT
    fs.order_item_id    AS id,
    fs.order_id,
    du.user_id,
    dp.product_id,
    fs.inventory_item_id,
    fs.status,
    fs.sale_price
FROM gold.fact_sales fs
LEFT JOIN gold.dim_user du
  ON du.user_key = fs.user_key
LEFT JOIN gold.dim_product dp
  ON dp.product_key = fs.product_key
"""

_PRODUCTS_SQL = """
SELECT
    product_id AS id,
    cost,
    category,
    name,
    brand,
    retail_price,
    department
FROM gold.dim_product
WHERE product_key <> -1
"""


def _unwrap_db_error(exc: Exception) -> Exception:
    """Return the underlying SQLAlchemy/DBAPI cause when wrapped by pandas."""
    return exc.__cause__ if exc.__cause__ is not None else exc


def _is_missing_relation_error(exc: Exception) -> bool:
    """Return True if an exception represents a missing table or view."""
    cause = _unwrap_db_error(exc)
    orig = getattr(cause, "orig", cause)
    pgcode = getattr(orig, "pgcode", None)
    message = str(cause).lower()
    return (
        isinstance(cause, ProgrammingError)
        and (pgcode == "42P01" or "does not exist" in message or "undefinedtable" in message)
    ) or "does not exist" in str(exc).lower()


def _is_connection_error(exc: Exception) -> bool:
    """Return True if an exception represents a database connectivity failure."""
    cause = _unwrap_db_error(exc)
    return isinstance(cause, (OperationalError, InterfaceError))


def _query_gold(
    sql: str,
    required_objects: Iterable[str],
    engine: Engine | None = None,
) -> pd.DataFrame:
    """Execute a read query against the gold schema with clear error reporting."""
    objects = ", ".join(required_objects)
    try:
        db_engine = engine if engine is not None else get_engine()
    except Exception as exc:
        raise GoldDataLoadError(
            "Failed to initialize PostgreSQL engine. "
            "Check DB_HOST, DB_PORT, DB_NAME, DB_USER, and DB_PASSWORD."
        ) from exc

    try:
        with db_engine.connect() as conn:
            return pd.read_sql(text(sql), conn)
    except (OperationalError, InterfaceError) as exc:
        raise GoldDataLoadError(
            f"Could not connect to PostgreSQL while querying ({objects}). "
            "Verify the database is running and DB_HOST, DB_PORT, DB_NAME, "
            "DB_USER, and DB_PASSWORD are configured correctly."
        ) from exc
    except (ProgrammingError, pd.errors.DatabaseError, SQLAlchemyError) as exc:
        if _is_connection_error(exc):
            raise GoldDataLoadError(
                f"PostgreSQL connection lost while querying ({objects}). "
                "Verify database availability and connection settings."
            ) from exc
        if _is_missing_relation_error(exc):
            raise GoldDataLoadError(
                f"Required gold schema object(s) missing when querying ({objects}). "
                "Ensure the gold schema tables and views have been built."
            ) from exc
        raise GoldDataLoadError(
            f"Failed to query gold schema objects ({objects}): {exc}"
        ) from exc


def load_users(engine: Engine | None = None) -> pd.DataFrame:
    """Load customer records from ``gold.dim_user`` and ``gold.dim_date``."""
    df = _query_gold(_USERS_SQL, ("gold.dim_user", "gold.dim_date"), engine=engine)
    if "created_at" in df.columns:
        df["created_at"] = pd.to_datetime(df["created_at"], utc=True)
    return df


def load_orders(engine: Engine | None = None) -> pd.DataFrame:
    """Load order records from ``gold.vw_orders``."""
    df = _query_gold(_ORDERS_SQL, ("gold.vw_orders",), engine=engine)
    for col in ("created_at", "returned_at", "shipped_at", "delivered_at"):
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], utc=True)
    return df


def load_order_items(engine: Engine | None = None) -> pd.DataFrame:
    """Load order-item sales records from ``gold.fact_sales`` and dimensions."""
    df = _query_gold(
        _ORDER_ITEMS_SQL,
        ("gold.fact_sales", "gold.dim_user", "gold.dim_product"),
        engine=engine,
    )
    if "sale_price" in df.columns:
        df["sale_price"] = df["sale_price"].astype(float)
    return df


def load_products(engine: Engine | None = None) -> pd.DataFrame:
    """Load product catalog records from ``gold.dim_product``."""
    df = _query_gold(_PRODUCTS_SQL, ("gold.dim_product",), engine=engine)
    for col in ("cost", "retail_price"):
        if col in df.columns:
            df[col] = df[col].astype(float)
    return df


def load_ml_datasets(
    engine: Engine | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Load ``(users, orders, order_items, products)`` from the PostgreSQL gold schema."""
    return (
        load_users(engine=engine),
        load_orders(engine=engine),
        load_order_items(engine=engine),
        load_products(engine=engine),
    )
