"""Inventory Intelligence data service over PostgreSQL Gold warehouse."""

from __future__ import annotations

from typing import Any

import pandas as pd
import streamlit as st

from streamlit_app.services.database import add_in_clause, run_query

DEFAULT_LOW_STOCK_THRESHOLD = 5

STOCK_STATUS_ORDER = ("Out of Stock", "Low Stock", "In Stock")


def classify_stock_status(
    available_qty: int | float | None,
    low_stock_threshold: int = DEFAULT_LOW_STOCK_THRESHOLD,
) -> str:
    """Classify a product's available stock quantity into Out of Stock, Low Stock, or In Stock."""
    if low_stock_threshold < 1:
        raise ValueError("low_stock_threshold must be >= 1.")
    if available_qty is None or pd.isna(available_qty):
        return "Out of Stock"
    qty = int(available_qty)
    if qty <= 0:
        return "Out of Stock"
    if qty <= int(low_stock_threshold):
        return "Low Stock"
    return "In Stock"


def _build_inventory_filter_clauses(
    departments: tuple[str, ...] | list[str] = (),
    categories: tuple[str, ...] | list[str] = (),
    brands: tuple[str, ...] | list[str] = (),
    distribution_centers: tuple[str, ...] | list[str] = (),
    search_text: str = "",
) -> tuple[str, dict[str, Any]]:
    """Build parameterized WHERE clauses on dim_product and dim_distribution_center."""
    clauses = ["dp.product_key <> -1"]
    params: dict[str, Any] = {}

    for col, vals, prefix in [
        ("dp.department", list(departments), "dept"),
        ("dp.category", list(categories), "cat"),
        ("dp.brand", list(brands), "brand"),
        ("dc.name", list(distribution_centers), "dc"),
    ]:
        add_in_clause(clauses, params, col, vals, prefix)

    if search_text and search_text.strip():
        params["search_pat"] = f"%{search_text.strip()}%"
        clauses.append(
            "(dp.name ILIKE :search_pat OR dp.brand ILIKE :search_pat OR dp.product_id ILIKE :search_pat)"
        )

    return "WHERE " + " AND ".join(clauses), params


@st.cache_data(ttl=300, show_spinner=False)
def get_inventory_filter_options() -> dict[str, list[str]]:
    """Discover real filter options from Gold inventory and product dimensions."""
    dcs = run_query(
        """
        SELECT DISTINCT name
        FROM gold.dim_distribution_center
        WHERE name IS NOT NULL
        ORDER BY name
        """
    )["name"].tolist()
    depts = run_query(
        """
        SELECT DISTINCT department
        FROM gold.dim_product
        WHERE product_key <> -1 AND department IS NOT NULL
        ORDER BY department
        """
    )["department"].tolist()
    cats = run_query(
        """
        SELECT DISTINCT category
        FROM gold.dim_product
        WHERE product_key <> -1 AND category IS NOT NULL
        ORDER BY category
        """
    )["category"].tolist()
    brands = run_query(
        """
        SELECT dp.brand
        FROM gold.fact_inventory fi
        JOIN gold.dim_product dp ON dp.product_key = fi.product_key
        WHERE dp.product_key <> -1 AND dp.brand IS NOT NULL
        GROUP BY dp.brand
        ORDER BY COUNT(*) DESC
        LIMIT 80
        """
    )["brand"].tolist()
    return {
        "distribution_centers": dcs,
        "departments": depts,
        "categories": cats,
        "brands": brands,
    }


@st.cache_data(ttl=180, show_spinner=False)
def get_inventory_kpis(
    low_stock_threshold: int = DEFAULT_LOW_STOCK_THRESHOLD,
    departments: tuple[str, ...] = (),
    categories: tuple[str, ...] = (),
    brands: tuple[str, ...] = (),
    distribution_centers: tuple[str, ...] = (),
) -> dict[str, Any]:
    """Compute core Inventory KPIs directly from Gold fact_inventory and dim_product."""
    if low_stock_threshold < 1:
        raise ValueError("low_stock_threshold must be >= 1.")

    where_sql, params = _build_inventory_filter_clauses(
        departments=departments,
        categories=categories,
        brands=brands,
        distribution_centers=distribution_centers,
    )
    params["low_thresh"] = int(low_stock_threshold)

    df = run_query(
        f"""
        WITH per_product AS (
            SELECT
                dp.product_key,
                COUNT(fi.inventory_item_id)::bigint AS total_items,
                COALESCE(SUM(CASE WHEN fi.is_sold = 0 THEN 1 ELSE 0 END), 0)::bigint AS available_qty,
                COALESCE(SUM(CASE WHEN fi.is_sold = 1 THEN 1 ELSE 0 END), 0)::bigint AS sold_qty,
                COALESCE(SUM(fi.cost) FILTER (WHERE fi.is_sold = 0), 0)::float AS in_stock_cost,
                COALESCE(SUM(dp.retail_price) FILTER (WHERE fi.is_sold = 0), 0)::float AS in_stock_retail_value
            FROM gold.dim_product dp
            LEFT JOIN gold.fact_inventory fi ON fi.product_key = dp.product_key
            LEFT JOIN gold.dim_distribution_center dc ON dc.dc_key = fi.dc_key
            {where_sql}
            GROUP BY dp.product_key
        )
        SELECT
            COUNT(*)::bigint AS total_products,
            COALESCE(SUM(total_items), 0)::bigint AS total_inventory_items,
            COALESCE(SUM(available_qty), 0)::bigint AS available_stock,
            COALESCE(SUM(sold_qty), 0)::bigint AS sold_items,
            COUNT(*) FILTER (WHERE available_qty = 0)::bigint AS out_of_stock_products,
            COUNT(*) FILTER (WHERE available_qty BETWEEN 1 AND :low_thresh)::bigint AS low_stock_products,
            COUNT(*) FILTER (WHERE available_qty > :low_thresh)::bigint AS healthy_stock_products,
            COALESCE(SUM(in_stock_cost), 0)::float AS inventory_cost_value,
            COALESCE(SUM(in_stock_retail_value), 0)::float AS inventory_retail_value
        FROM per_product
        """,
        params,
    )
    if df.empty:
        return {
            "total_products": 0,
            "total_inventory_items": 0,
            "available_stock": 0,
            "sold_items": 0,
            "sold_pct": 0.0,
            "out_of_stock_products": 0,
            "low_stock_products": 0,
            "healthy_stock_products": 0,
            "inventory_cost_value": 0.0,
            "inventory_retail_value": 0.0,
            "low_stock_threshold": int(low_stock_threshold),
        }

    row = df.iloc[0].to_dict()
    total_items = int(row.get("total_inventory_items") or 0)
    sold_items = int(row.get("sold_items") or 0)
    row["sold_pct"] = (sold_items / total_items * 100.0) if total_items else 0.0
    row["low_stock_threshold"] = int(low_stock_threshold)
    return {
        k: (float(v) if isinstance(v, float) else (int(v) if isinstance(v, (int,)) else v))
        for k, v in row.items()
    }


@st.cache_data(ttl=180, show_spinner=False)
def get_inventory_by_distribution_center() -> pd.DataFrame:
    """Aggregate inventory status by distribution center using gold.vw_inventory_status."""
    return run_query(
        """
        SELECT
            distribution_center,
            SUM(total_items)::bigint AS total_items,
            SUM(sold_items)::bigint AS sold_items,
            SUM(in_stock_items)::bigint AS in_stock_items,
            ROUND(SUM(sold_items)::numeric / NULLIF(SUM(total_items), 0) * 100, 2)::float AS sold_pct,
            COALESCE(SUM(in_stock_cost), 0)::float AS in_stock_cost
        FROM gold.vw_inventory_status
        GROUP BY distribution_center
        ORDER BY in_stock_items DESC
        """
    )


@st.cache_data(ttl=180, show_spinner=False)
def get_inventory_by_category_and_brand(
    departments: tuple[str, ...] = (),
    categories: tuple[str, ...] = (),
    brands: tuple[str, ...] = (),
    distribution_centers: tuple[str, ...] = (),
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return inventory distribution by category/department and top brands."""
    where_sql, params = _build_inventory_filter_clauses(
        departments=departments,
        categories=categories,
        brands=brands,
        distribution_centers=distribution_centers,
    )
    cat_df = run_query(
        f"""
        SELECT
            dp.department,
            dp.category,
            COUNT(DISTINCT dp.product_key)::bigint AS product_count,
            COUNT(fi.inventory_item_id)::bigint AS total_items,
            COALESCE(SUM(CASE WHEN fi.is_sold = 0 THEN 1 ELSE 0 END), 0)::bigint AS available_stock,
            COALESCE(SUM(CASE WHEN fi.is_sold = 1 THEN 1 ELSE 0 END), 0)::bigint AS sold_items,
            COALESCE(SUM(fi.cost) FILTER (WHERE fi.is_sold = 0), 0)::float AS in_stock_cost
        FROM gold.fact_inventory fi
        JOIN gold.dim_product dp ON dp.product_key = fi.product_key
        JOIN gold.dim_distribution_center dc ON dc.dc_key = fi.dc_key
        {where_sql}
        GROUP BY dp.department, dp.category
        ORDER BY available_stock DESC
        """,
        params,
    )
    brand_df = run_query(
        f"""
        SELECT
            dp.brand,
            COUNT(DISTINCT dp.product_key)::bigint AS product_count,
            COUNT(fi.inventory_item_id)::bigint AS total_items,
            COALESCE(SUM(CASE WHEN fi.is_sold = 0 THEN 1 ELSE 0 END), 0)::bigint AS available_stock,
            COALESCE(SUM(CASE WHEN fi.is_sold = 1 THEN 1 ELSE 0 END), 0)::bigint AS sold_items,
            COALESCE(SUM(fi.cost) FILTER (WHERE fi.is_sold = 0), 0)::float AS in_stock_cost
        FROM gold.fact_inventory fi
        JOIN gold.dim_product dp ON dp.product_key = fi.product_key
        JOIN gold.dim_distribution_center dc ON dc.dc_key = fi.dc_key
        {where_sql}
        GROUP BY dp.brand
        ORDER BY available_stock DESC
        LIMIT 20
        """,
        params,
    )
    return cat_df, brand_df


@st.cache_data(ttl=180, show_spinner=False)
def get_product_stock_distribution_and_extremes(
    low_stock_threshold: int = DEFAULT_LOW_STOCK_THRESHOLD,
    departments: tuple[str, ...] = (),
    categories: tuple[str, ...] = (),
    brands: tuple[str, ...] = (),
    distribution_centers: tuple[str, ...] = (),
    limit: int = 15,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Compute product stock histogram, highest-stock products, and lowest-stock products."""
    where_sql, params = _build_inventory_filter_clauses(
        departments=departments,
        categories=categories,
        brands=brands,
        distribution_centers=distribution_centers,
    )
    params["lim"] = int(limit)
    params["low_thresh"] = int(low_stock_threshold)

    dist_df = run_query(
        f"""
        WITH per_product AS (
            SELECT
                dp.product_key,
                COALESCE(SUM(CASE WHEN fi.is_sold = 0 THEN 1 ELSE 0 END), 0)::int AS available_qty
            FROM gold.dim_product dp
            LEFT JOIN gold.fact_inventory fi ON fi.product_key = dp.product_key
            LEFT JOIN gold.dim_distribution_center dc ON dc.dc_key = fi.dc_key
            {where_sql}
            GROUP BY dp.product_key
        )
        SELECT
            available_qty,
            COUNT(*)::bigint AS product_count
        FROM per_product
        GROUP BY available_qty
        ORDER BY available_qty
        """,
        params,
    )

    def _fetch_extremes(dc_fallback: str, order_sql: str) -> pd.DataFrame:
        return run_query(
            f"""
            SELECT
                dp.product_id,
                dp.name AS product_name,
                dp.brand,
                dp.category,
                COALESCE(MAX(dc.name), '{dc_fallback}') AS distribution_center,
                COALESCE(SUM(CASE WHEN fi.is_sold = 0 THEN 1 ELSE 0 END), 0)::bigint AS available_qty,
                COALESCE(SUM(CASE WHEN fi.is_sold = 1 THEN 1 ELSE 0 END), 0)::bigint AS sold_qty,
                COALESCE(SUM(fi.cost) FILTER (WHERE fi.is_sold = 0), 0)::float AS in_stock_cost
            FROM gold.dim_product dp
            LEFT JOIN gold.fact_inventory fi ON fi.product_key = dp.product_key
            LEFT JOIN gold.dim_distribution_center dc ON dc.dc_key = fi.dc_key
            {where_sql}
            GROUP BY dp.product_key, dp.product_id, dp.name, dp.brand, dp.category
            ORDER BY {order_sql}
            LIMIT :lim
            """,
            params,
        )

    highest_df = _fetch_extremes("Unassigned", "available_qty DESC, in_stock_cost DESC")
    lowest_df = _fetch_extremes("No Inventory Units", "available_qty ASC, dp.product_id ASC")

    for frame in (highest_df, lowest_df):
        if not frame.empty:
            frame["inventory_status"] = frame["available_qty"].apply(
                lambda q: classify_stock_status(q, low_stock_threshold=low_stock_threshold)
            )

    return dist_df, highest_df, lowest_df


@st.cache_data(ttl=180, show_spinner=False)
def get_inventory_availability_trend(
    departments: tuple[str, ...] = (),
    categories: tuple[str, ...] = (),
    brands: tuple[str, ...] = (),
    distribution_centers: tuple[str, ...] = (),
) -> pd.DataFrame:
    """Compute monthly inventory intake vs. units sold and cumulative net available stock."""
    where_sql, params = _build_inventory_filter_clauses(
        departments=departments,
        categories=categories,
        brands=brands,
        distribution_centers=distribution_centers,
    )
    df = run_query(
        f"""
        WITH intake AS (
            SELECT
                DATE_TRUNC('month', dc_d.full_date)::date AS period_date,
                COUNT(*)::bigint AS units_received
            FROM gold.fact_inventory fi
            JOIN gold.dim_product dp ON dp.product_key = fi.product_key
            JOIN gold.dim_distribution_center dc ON dc.dc_key = fi.dc_key
            JOIN gold.dim_date dc_d ON dc_d.date_key = fi.created_date_key
            {where_sql} AND fi.created_date_key <> -1
            GROUP BY 1
        ),
        sold AS (
            SELECT
                DATE_TRUNC('month', ds_d.full_date)::date AS period_date,
                COUNT(*)::bigint AS units_sold
            FROM gold.fact_inventory fi
            JOIN gold.dim_product dp ON dp.product_key = fi.product_key
            JOIN gold.dim_distribution_center dc ON dc.dc_key = fi.dc_key
            JOIN gold.dim_date ds_d ON ds_d.date_key = fi.sold_date_key
            {where_sql} AND fi.sold_date_key <> -1
            GROUP BY 1
        )
        SELECT
            COALESCE(i.period_date, s.period_date) AS period_date,
            COALESCE(i.units_received, 0)::bigint AS units_received,
            COALESCE(s.units_sold, 0)::bigint AS units_sold
        FROM intake i
        FULL OUTER JOIN sold s ON s.period_date = i.period_date
        ORDER BY period_date
        """,
        params,
    )
    if not df.empty:
        df["period_label"] = pd.to_datetime(df["period_date"]).dt.strftime("%Y-%m")
        df["net_change"] = df["units_received"] - df["units_sold"]
        df["cumulative_available_stock"] = df["net_change"].cumsum()
    return df


def query_inventory_details(
    low_stock_threshold: int = DEFAULT_LOW_STOCK_THRESHOLD,
    departments: tuple[str, ...] = (),
    categories: tuple[str, ...] = (),
    brands: tuple[str, ...] = (),
    distribution_centers: tuple[str, ...] = (),
    status_filter: tuple[str, ...] = (),
    search_text: str = "",
    sort_by: str = "available_qty",
    sort_dir: str = "ASC",
    page: int = 1,
    page_size: int = 50,
) -> tuple[pd.DataFrame, int]:
    """Query paginated product-level inventory details with status classification."""
    where_sql, params = _build_inventory_filter_clauses(
        departments=departments,
        categories=categories,
        brands=brands,
        distribution_centers=distribution_centers,
        search_text=search_text,
    )
    params["low_thresh"] = int(low_stock_threshold)

    having_clauses: list[str] = []
    if status_filter:
        status_conds: list[str] = []
        if "Out of Stock" in status_filter:
            status_conds.append("COALESCE(SUM(CASE WHEN fi.is_sold = 0 THEN 1 ELSE 0 END), 0) = 0")
        if "Low Stock" in status_filter:
            status_conds.append(
                "COALESCE(SUM(CASE WHEN fi.is_sold = 0 THEN 1 ELSE 0 END), 0) BETWEEN 1 AND :low_thresh"
            )
        if "In Stock" in status_filter:
            status_conds.append(
                "COALESCE(SUM(CASE WHEN fi.is_sold = 0 THEN 1 ELSE 0 END), 0) > :low_thresh"
            )
        if status_conds:
            having_clauses.append("(" + " OR ".join(status_conds) + ")")

    having_sql = f"HAVING {' AND '.join(having_clauses)}" if having_clauses else ""

    allowed_sort = {
        "available_qty": "available_qty",
        "sold_qty": "sold_qty",
        "total_units": "total_units",
        "in_stock_cost": "in_stock_cost",
        "product_name": "product_name",
        "brand": "brand",
        "distribution_center": "distribution_center",
    }
    order_col = allowed_sort.get(sort_by, "available_qty")
    direction = "DESC" if str(sort_dir).upper() == "DESC" else "ASC"

    base_cte = f"""
        WITH grouped AS (
            SELECT
                dp.product_id,
                dp.name AS product_name,
                dp.brand,
                dp.category,
                dp.department,
                COALESCE(MAX(dc.name), 'No Inventory Units') AS distribution_center,
                COALESCE(SUM(CASE WHEN fi.is_sold = 0 THEN 1 ELSE 0 END), 0)::bigint AS available_qty,
                COALESCE(SUM(CASE WHEN fi.is_sold = 1 THEN 1 ELSE 0 END), 0)::bigint AS sold_qty,
                COUNT(fi.inventory_item_id)::bigint AS total_units,
                COALESCE(SUM(fi.cost) FILTER (WHERE fi.is_sold = 0), 0)::float AS in_stock_cost
            FROM gold.dim_product dp
            LEFT JOIN gold.fact_inventory fi ON fi.product_key = dp.product_key
            LEFT JOIN gold.dim_distribution_center dc ON dc.dc_key = fi.dc_key
            {where_sql}
            GROUP BY dp.product_key, dp.product_id, dp.name, dp.brand, dp.category, dp.department
            {having_sql}
        )
    """

    total_df = run_query(f"{base_cte} SELECT COUNT(*)::bigint AS total FROM grouped", params)
    total_rows = int(total_df.iloc[0]["total"]) if not total_df.empty else 0

    safe_size = max(1, min(int(page_size), 250))
    safe_page = max(1, int(page))
    offset = (safe_page - 1) * safe_size

    data_params = {**params, "lim": safe_size, "off": offset}
    df = run_query(
        f"""
        {base_cte}
        SELECT
            product_id,
            product_name,
            brand,
            category,
            department,
            distribution_center,
            available_qty,
            sold_qty,
            total_units,
            ROUND(in_stock_cost::numeric, 2)::float AS in_stock_cost,
            CASE
                WHEN available_qty = 0 THEN 'Out of Stock'
                WHEN available_qty <= :low_thresh THEN 'Low Stock'
                ELSE 'In Stock'
            END AS inventory_status
        FROM grouped
        ORDER BY {order_col} {direction}, product_id ASC
        LIMIT :lim OFFSET :off
        """,
        data_params,
    )
    return df, total_rows
