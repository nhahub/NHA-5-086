"""Read-only analytics, BI, and Data Explorer queries over the PostgreSQL Gold schema."""

from __future__ import annotations

from datetime import date
from typing import Any

import pandas as pd
import streamlit as st

from streamlit_app.services.database import run_query, run_scalar

NUMERIC_PG_TYPES = {
    "smallint",
    "integer",
    "bigint",
    "numeric",
    "decimal",
    "real",
    "double precision",
}

TEXT_PG_TYPES = {"text", "character varying", "character", "varchar"}


def _quote_ident(ident: str) -> str:
    """Safely quote a validated PostgreSQL identifier."""
    if not ident or '"' in ident or ";" in ident:
        raise ValueError(f"Invalid SQL identifier: {ident!r}")
    return f'"{ident}"'


@st.cache_data(ttl=300, show_spinner=False)
def get_executive_kpis() -> dict[str, Any]:
    """Compute core executive KPIs directly from Gold warehouse tables."""
    sales_df = run_query(
        """
        SELECT
            COUNT(DISTINCT fs.order_id) AS total_orders,
            COUNT(*) AS total_units_sold,
            COUNT(DISTINCT CASE WHEN fs.user_key <> -1 THEN fs.user_key END) AS ordering_customers,
            COALESCE(SUM(fs.sale_price), 0)::float AS total_revenue,
            COALESCE(SUM(fs.cost), 0)::float AS total_cost,
            COALESCE(SUM(fs.profit), 0)::float AS total_profit,
            MIN(dd.full_date) AS min_order_date,
            MAX(dd.full_date) AS max_order_date
        FROM gold.fact_sales fs
        JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
        WHERE fs.order_date_key <> -1
        """
    )
    row = sales_df.iloc[0].to_dict()
    total_customers = int(
        run_scalar("SELECT COUNT(*) FROM gold.dim_user WHERE user_key <> -1") or 0
    )
    total_products = int(
        run_scalar("SELECT COUNT(*) FROM gold.dim_product WHERE product_key <> -1") or 0
    )

    total_orders = int(row["total_orders"])
    ordering_customers = int(row["ordering_customers"])
    total_revenue = float(row["total_revenue"])
    total_profit = float(row["total_profit"])

    row["total_customers"] = total_customers
    row["total_products"] = total_products
    row["avg_order_value"] = total_revenue / total_orders if total_orders else 0.0
    row["avg_rev_per_ordering_customer"] = (
        total_revenue / ordering_customers if ordering_customers else 0.0
    )
    row["avg_rev_per_registered_customer"] = (
        total_revenue / total_customers if total_customers else 0.0
    )
    row["profit_margin_pct"] = (
        (total_profit / total_revenue) * 100.0 if total_revenue else 0.0
    )
    return row


@st.cache_data(ttl=300, show_spinner=False)
def get_monthly_sales() -> pd.DataFrame:
    """Load chronological monthly sales metrics from gold.vw_monthly_sales."""
    df = run_query(
        """
        SELECT
            year::int AS year,
            month::int AS month,
            TRIM(month_name) AS month_name,
            orders::bigint AS orders,
            items_sold::bigint AS items_sold,
            customers::bigint AS customers,
            revenue::float AS revenue,
            profit::float AS profit,
            margin_pct::float AS margin_pct,
            avg_order_value::float AS avg_order_value
        FROM gold.vw_monthly_sales
        ORDER BY year, month
        """
    )
    if not df.empty:
        df["period"] = pd.to_datetime(
            dict(year=df["year"], month=df["month"], day=1)
        )
        df["period_label"] = df["period"].dt.strftime("%Y-%m")
    return df


@st.cache_data(ttl=300, show_spinner=False)
def get_order_status_summary() -> pd.DataFrame:
    """Aggregate order counts and revenue by status from gold.vw_orders."""
    return run_query(
        """
        SELECT
            status,
            COUNT(*)::bigint AS order_count,
            COALESCE(SUM(revenue), 0)::float AS revenue,
            COALESCE(SUM(profit), 0)::float AS profit
        FROM gold.vw_orders
        GROUP BY status
        ORDER BY order_count DESC
        """
    )


@st.cache_data(ttl=300, show_spinner=False)
def get_top_categories(limit: int = 12) -> pd.DataFrame:
    """Load top categories by revenue from gold.vw_category_performance."""
    return run_query(
        """
        SELECT
            department,
            category,
            items_sold::bigint AS items_sold,
            revenue::float AS revenue,
            profit::float AS profit,
            margin_pct::float AS margin_pct,
            return_rate_pct::float AS return_rate_pct
        FROM gold.vw_category_performance
        ORDER BY revenue DESC
        LIMIT :limit
        """,
        {"limit": int(limit)},
    )


@st.cache_data(ttl=300, show_spinner=False)
def get_customer_segments_summary() -> pd.DataFrame:
    """Aggregate customer segment distribution from gold.vw_customer_segments."""
    return run_query(
        """
        SELECT
            segment,
            COUNT(*)::bigint AS customers,
            COALESCE(SUM(orders), 0)::bigint AS total_orders,
            COALESCE(SUM(revenue), 0)::float AS total_revenue,
            COALESCE(SUM(profit), 0)::float AS total_profit,
            COALESCE(AVG(revenue), 0)::float AS avg_revenue
        FROM gold.vw_customer_segments
        GROUP BY segment
        ORDER BY total_revenue DESC
        """
    )


@st.cache_data(ttl=300, show_spinner=False)
def get_executive_observations() -> list[dict[str, str]]:
    """Compute factual, query-backed observations from the Gold schema."""
    observations: list[dict[str, str]] = []

    monthly = get_monthly_sales()
    if len(monthly) >= 2:
        peak = monthly.loc[monthly["revenue"].idxmax()]
        complete_months = monthly[monthly["period_label"] < monthly["period_label"].max()]
        latest_full = complete_months.iloc[-1] if not complete_months.empty else monthly.iloc[-1]
        prev_full = complete_months.iloc[-2] if len(complete_months) >= 2 else monthly.iloc[-2]
        mom = (
            ((latest_full["revenue"] - prev_full["revenue"]) / prev_full["revenue"]) * 100.0
            if prev_full["revenue"]
            else 0.0
        )
        observations.append(
            {
                "tag": "REVENUE PEAK",
                "text": (
                    f"Highest recorded monthly revenue occurred in <strong>{peak['period_label']}</strong> "
                    f"at <strong>${peak['revenue']:,.2f}</strong> across {int(peak['orders']):,} orders "
                    f"({peak['margin_pct']:.2f}% margin)."
                ),
            }
        )
        observations.append(
            {
                "tag": "MOMENTUM",
                "text": (
                    f"Last full month (<strong>{latest_full['period_label']}</strong>) generated "
                    f"<strong>${latest_full['revenue']:,.2f}</strong> ({mom:+.1f}% vs. {prev_full['period_label']}). "
                    f"Note: {monthly.iloc[-1]['period_label']} is a partial month ending 2022-06-08."
                ),
            }
        )

    cats = get_top_categories(limit=1)
    if not cats.empty:
        top_cat = cats.iloc[0]
        observations.append(
            {
                "tag": "TOP CATEGORY",
                "text": (
                    f"<strong>{top_cat['category']}</strong> ({top_cat['department']}) leads category revenue "
                    f"at <strong>${top_cat['revenue']:,.2f}</strong> with a <strong>{top_cat['margin_pct']:.2f}%</strong> "
                    f"profit margin and {top_cat['return_rate_pct']:.2f}% return rate."
                ),
            }
        )

    segs = get_customer_segments_summary()
    if not segs.empty:
        total_seg_cust = int(segs["customers"].sum())
        churned = segs[segs["segment"] == "Churned"]
        if not churned.empty and total_seg_cust > 0:
            c_row = churned.iloc[0]
            share = (int(c_row["customers"]) / total_seg_cust) * 100.0
            observations.append(
                {
                    "tag": "RETENTION",
                    "text": (
                        f"In <code>gold.vw_customer_segments</code> (reference date 2022-06-08), "
                        f"<strong>{int(c_row['customers']):,}</strong> ordering customers "
                        f"(<strong>{share:.1f}%</strong>) have not purchased in &ge;365 days."
                    ),
                }
            )

    statuses = get_order_status_summary()
    if not statuses.empty:
        total_o = int(statuses["order_count"].sum())
        ret = statuses[statuses["status"].isin(["Returned", "Cancelled"])]
        if total_o > 0 and not ret.empty:
            ret_cnt = int(ret["order_count"].sum())
            observations.append(
                {
                    "tag": "FULFILLMENT",
                    "text": (
                        f"<strong>{ret_cnt:,}</strong> of {total_o:,} orders "
                        f"(<strong>{(ret_cnt / total_o) * 100:.1f}%</strong>) are Returned or Cancelled; "
                        f"the remaining orders are Complete, Shipped, or Processing."
                    ),
                }
            )

    return observations


# =============================================================================
# DATA EXPLORER SERVICE
# =============================================================================

@st.cache_data(ttl=300, show_spinner=False)
def list_gold_objects() -> pd.DataFrame:
    """Discover all tables and views in the PostgreSQL gold schema with row counts."""
    objs = run_query(
        """
        SELECT
            table_name,
            table_type
        FROM information_schema.tables
        WHERE table_schema = 'gold'
        ORDER BY table_type, table_name
        """
    )
    rows: list[dict[str, Any]] = []
    for rec in objs.itertuples():
        t_name = str(rec.table_name)
        q_name = _quote_ident(t_name)
        cnt = int(run_scalar(f"SELECT COUNT(*) FROM gold.{q_name}") or 0)
        col_cnt = int(
            run_scalar(
                """
                SELECT COUNT(*)
                FROM information_schema.columns
                WHERE table_schema = 'gold' AND table_name = :t
                """,
                {"t": t_name},
            )
            or 0
        )
        rows.append(
            {
                "object_name": t_name,
                "object_type": "Table" if rec.table_type == "BASE TABLE" else "View",
                "row_count": cnt,
                "column_count": col_cnt,
            }
        )
    return pd.DataFrame(rows)


@st.cache_data(ttl=300, show_spinner=False)
def get_gold_columns(table_name: str) -> pd.DataFrame:
    """Return column metadata (name, data_type, is_nullable) for a Gold object."""
    valid_objects = set(list_gold_objects()["object_name"].tolist())
    if table_name not in valid_objects:
        raise ValueError(f"Unknown gold object: {table_name!r}")

    return run_query(
        """
        SELECT
            ordinal_position AS position,
            column_name,
            data_type,
            is_nullable
        FROM information_schema.columns
        WHERE table_schema = 'gold' AND table_name = :table_name
        ORDER BY ordinal_position
        """,
        {"table_name": table_name},
    )


def get_distinct_column_values(table_name: str, column_name: str, limit: int = 50) -> list[Any]:
    """Return top distinct values for a validated Gold column (for filter dropdowns)."""
    cols_df = get_gold_columns(table_name)
    valid_cols = set(cols_df["column_name"].tolist())
    if column_name not in valid_cols:
        raise ValueError(f"Unknown column {column_name!r} for gold.{table_name}")

    q_tbl = _quote_ident(table_name)
    q_col = _quote_ident(column_name)
    df = run_query(
        f"""
        SELECT DISTINCT {q_col} AS val
        FROM gold.{q_tbl}
        WHERE {q_col} IS NOT NULL
        ORDER BY 1
        LIMIT :lim
        """,
        {"lim": int(limit)},
    )
    return df["val"].tolist()


def query_gold_explorer(
    table_name: str,
    selected_columns: list[str] | None = None,
    search_text: str = "",
    column_filters: dict[str, Any] | None = None,
    sort_column: str | None = None,
    sort_direction: str = "ASC",
    page: int = 1,
    page_size: int = 50,
) -> tuple[pd.DataFrame, int]:
    """Query a Gold table or view using safe SQL pagination, search, and filtering."""
    cols_df = get_gold_columns(table_name)
    col_types = dict(zip(cols_df["column_name"], cols_df["data_type"]))
    all_cols = cols_df["column_name"].tolist()

    chosen_cols = [c for c in (selected_columns or all_cols) if c in col_types]
    if not chosen_cols:
        chosen_cols = all_cols

    select_clause = ", ".join(_quote_ident(c) for c in chosen_cols)
    q_tbl = _quote_ident(table_name)

    where_clauses: list[str] = []
    params: dict[str, Any] = {}

    if search_text and search_text.strip():
        pattern = f"%{search_text.strip()}%"
        params["search_pattern"] = pattern
        searchable = [c for c, dt in col_types.items() if dt in TEXT_PG_TYPES]
        if not searchable:
            searchable = all_cols[:4]
        or_parts = [f"CAST({_quote_ident(c)} AS TEXT) ILIKE :search_pattern" for c in searchable]
        where_clauses.append("(" + " OR ".join(or_parts) + ")")

    if column_filters:
        for idx, (col, spec) in enumerate(column_filters.items()):
            if col not in col_types or spec is None:
                continue
            q_col = _quote_ident(col)
            dtype = col_types[col]
            if isinstance(spec, dict):
                if spec.get("min") is not None:
                    p_key = f"f_min_{idx}"
                    where_clauses.append(f"{q_col} >= :{p_key}")
                    params[p_key] = spec["min"]
                if spec.get("max") is not None:
                    p_key = f"f_max_{idx}"
                    where_clauses.append(f"{q_col} <= :{p_key}")
                    params[p_key] = spec["max"]
                if spec.get("values"):
                    vals = list(spec["values"])
                    placeholders = []
                    for v_idx, v in enumerate(vals):
                        p_key = f"f_in_{idx}_{v_idx}"
                        params[p_key] = v
                        placeholders.append(f":{p_key}")
                    where_clauses.append(f"{q_col} IN ({', '.join(placeholders)})")
                if spec.get("contains"):
                    p_key = f"f_like_{idx}"
                    params[p_key] = f"%{spec['contains']}%"
                    where_clauses.append(f"CAST({q_col} AS TEXT) ILIKE :{p_key}")
            elif dtype in TEXT_PG_TYPES:
                p_key = f"f_eq_{idx}"
                params[p_key] = f"%{spec}%"
                where_clauses.append(f"CAST({q_col} AS TEXT) ILIKE :{p_key}")

    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""

    order_sql = ""
    if sort_column and sort_column in col_types:
        direction = "DESC" if str(sort_direction).upper() == "DESC" else "ASC"
        order_sql = f"ORDER BY {_quote_ident(sort_column)} {direction} NULLS LAST"

    total_rows = int(
        run_scalar(f"SELECT COUNT(*) FROM gold.{q_tbl} {where_sql}", params) or 0
    )

    safe_page_size = max(1, min(int(page_size), 500))
    safe_page = max(1, int(page))
    offset = (safe_page - 1) * safe_page_size

    data_params = {**params, "lim": safe_page_size, "off": offset}
    df = run_query(
        f"""
        SELECT {select_clause}
        FROM gold.{q_tbl}
        {where_sql}
        {order_sql}
        LIMIT :lim OFFSET :off
        """,
        data_params,
    )
    return df, total_rows


# =============================================================================
# BUSINESS INTELLIGENCE QUERIES (FILTER-DRIVEN)
# =============================================================================

@st.cache_data(ttl=300, show_spinner=False)
def get_bi_filter_options() -> dict[str, Any]:
    """Discover real filter dimensions from Gold tables."""
    date_bounds = run_query(
        """
        SELECT
            MIN(dd.full_date) AS min_date,
            MAX(dd.full_date) AS max_date
        FROM gold.fact_sales fs
        JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
        WHERE fs.order_date_key <> -1
        """
    ).iloc[0]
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
        FROM gold.fact_sales fs
        JOIN gold.dim_product dp ON dp.product_key = fs.product_key
        WHERE dp.product_key <> -1 AND dp.brand IS NOT NULL
        GROUP BY dp.brand
        ORDER BY SUM(fs.sale_price) DESC
        LIMIT 60
        """
    )["brand"].tolist()
    statuses = run_query(
        """
        SELECT DISTINCT status
        FROM gold.fact_sales
        WHERE status IS NOT NULL
        ORDER BY status
        """
    )["status"].tolist()

    return {
        "min_date": date_bounds["min_date"],
        "max_date": date_bounds["max_date"],
        "departments": depts,
        "categories": cats,
        "top_brands": brands,
        "statuses": statuses,
    }


def _build_bi_where(
    start_date: date,
    end_date: date,
    departments: list[str] | None,
    categories: list[str] | None,
    brands: list[str] | None,
    statuses: list[str] | None,
) -> tuple[str, dict[str, Any]]:
    clauses = [
        "fs.order_date_key <> -1",
        "dd.full_date >= :start_date",
        "dd.full_date <= :end_date",
    ]
    params: dict[str, Any] = {"start_date": start_date, "end_date": end_date}

    for col, vals, prefix in [
        ("dp.department", departments, "dept"),
        ("dp.category", categories, "cat"),
        ("dp.brand", brands, "brand"),
        ("fs.status", statuses, "status"),
    ]:
        if vals:
            phs = []
            for i, v in enumerate(vals):
                k = f"{prefix}_{i}"
                params[k] = v
                phs.append(f":{k}")
            clauses.append(f"{col} IN ({', '.join(phs)})")

    return "WHERE " + " AND ".join(clauses), params


@st.cache_data(ttl=180, show_spinner=False)
def get_bi_summary_and_monthly(
    start_date: date,
    end_date: date,
    departments: tuple[str, ...],
    categories: tuple[str, ...],
    brands: tuple[str, ...],
    statuses: tuple[str, ...],
) -> tuple[dict[str, Any], pd.DataFrame]:
    """Compute filtered BI headline metrics and monthly trend."""
    where_sql, params = _build_bi_where(
        start_date,
        end_date,
        list(departments),
        list(categories),
        list(brands),
        list(statuses),
    )
    monthly = run_query(
        f"""
        SELECT
            dd.year::int AS year,
            dd.month::int AS month,
            TO_CHAR(DATE_TRUNC('month', dd.full_date), 'YYYY-MM') AS period_label,
            COUNT(DISTINCT fs.order_id)::bigint AS orders,
            COUNT(*)::bigint AS units_sold,
            COUNT(DISTINCT fs.user_key)::bigint AS active_customers,
            COALESCE(SUM(fs.sale_price), 0)::float AS revenue,
            COALESCE(SUM(fs.cost), 0)::float AS cost,
            COALESCE(SUM(fs.profit), 0)::float AS profit,
            ROUND(COALESCE(SUM(fs.profit), 0) / NULLIF(SUM(fs.sale_price), 0) * 100, 2)::float AS margin_pct,
            ROUND(COALESCE(SUM(fs.sale_price), 0) / NULLIF(COUNT(DISTINCT fs.order_id), 0), 2)::float AS avg_order_value
        FROM gold.fact_sales fs
        JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
        JOIN gold.dim_product dp ON dp.product_key = fs.product_key
        {where_sql}
        GROUP BY dd.year, dd.month, DATE_TRUNC('month', dd.full_date)
        ORDER BY dd.year, dd.month
        """,
        params,
    )
    totals = run_query(
        f"""
        SELECT
            COUNT(DISTINCT fs.order_id)::bigint AS total_orders,
            COUNT(*)::bigint AS total_units,
            COUNT(DISTINCT CASE WHEN fs.user_key <> -1 THEN fs.user_key END)::bigint AS unique_customers,
            COALESCE(SUM(fs.sale_price), 0)::float AS total_revenue,
            COALESCE(SUM(fs.profit), 0)::float AS total_profit,
            ROUND(COALESCE(SUM(fs.profit), 0) / NULLIF(SUM(fs.sale_price), 0) * 100, 2)::float AS margin_pct,
            ROUND(COALESCE(SUM(fs.sale_price), 0) / NULLIF(COUNT(DISTINCT fs.order_id), 0), 2)::float AS avg_order_value,
            ROUND(COUNT(*) FILTER (WHERE fs.returned_date_key > 0)::numeric / NULLIF(COUNT(*), 0) * 100, 2)::float AS return_rate_pct
        FROM gold.fact_sales fs
        JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
        JOIN gold.dim_product dp ON dp.product_key = fs.product_key
        {where_sql}
        """,
        params,
    ).iloc[0].to_dict()
    return totals, monthly


@st.cache_data(ttl=180, show_spinner=False)
def get_bi_product_and_brand(
    start_date: date,
    end_date: date,
    departments: tuple[str, ...],
    categories: tuple[str, ...],
    brands: tuple[str, ...],
    statuses: tuple[str, ...],
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Compute filtered category, brand, and top product analytics."""
    where_sql, params = _build_bi_where(
        start_date,
        end_date,
        list(departments),
        list(categories),
        list(brands),
        list(statuses),
    )
    cats = run_query(
        f"""
        SELECT
            dp.department,
            dp.category,
            COUNT(*)::bigint AS items_sold,
            COALESCE(SUM(fs.sale_price), 0)::float AS revenue,
            COALESCE(SUM(fs.profit), 0)::float AS profit,
            ROUND(COALESCE(SUM(fs.profit), 0) / NULLIF(SUM(fs.sale_price), 0) * 100, 2)::float AS margin_pct,
            ROUND(COUNT(*) FILTER (WHERE fs.returned_date_key > 0)::numeric / NULLIF(COUNT(*), 0) * 100, 2)::float AS return_rate_pct
        FROM gold.fact_sales fs
        JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
        JOIN gold.dim_product dp ON dp.product_key = fs.product_key
        {where_sql}
        GROUP BY dp.department, dp.category
        ORDER BY revenue DESC
        """,
        params,
    )
    brand_df = run_query(
        f"""
        SELECT
            dp.brand,
            COUNT(DISTINCT fs.product_key)::bigint AS products,
            COUNT(DISTINCT fs.order_id)::bigint AS orders,
            COALESCE(SUM(fs.sale_price), 0)::float AS revenue,
            COALESCE(SUM(fs.profit), 0)::float AS profit,
            ROUND(COALESCE(SUM(fs.profit), 0) / NULLIF(SUM(fs.sale_price), 0) * 100, 2)::float AS margin_pct
        FROM gold.fact_sales fs
        JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
        JOIN gold.dim_product dp ON dp.product_key = fs.product_key
        {where_sql}
        GROUP BY dp.brand
        ORDER BY revenue DESC
        LIMIT 20
        """,
        params,
    )
    prod_df = run_query(
        f"""
        SELECT
            dp.product_id,
            dp.name AS product_name,
            dp.brand,
            dp.category,
            COUNT(*)::bigint AS items_sold,
            COALESCE(SUM(fs.sale_price), 0)::float AS revenue,
            COALESCE(SUM(fs.profit), 0)::float AS profit,
            ROUND(COALESCE(SUM(fs.profit), 0) / NULLIF(SUM(fs.sale_price), 0) * 100, 2)::float AS margin_pct
        FROM gold.fact_sales fs
        JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
        JOIN gold.dim_product dp ON dp.product_key = fs.product_key
        {where_sql}
        GROUP BY dp.product_id, dp.name, dp.brand, dp.category
        ORDER BY revenue DESC
        LIMIT 20
        """,
        params,
    )
    return cats, brand_df, prod_df


@st.cache_data(ttl=180, show_spinner=False)
def get_bi_customer_and_geo(
    start_date: date,
    end_date: date,
    departments: tuple[str, ...],
    categories: tuple[str, ...],
    brands: tuple[str, ...],
    statuses: tuple[str, ...],
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Compute filtered customer demographic, acquisition, and geographic analytics."""
    where_sql, params = _build_bi_where(
        start_date,
        end_date,
        list(departments),
        list(categories),
        list(brands),
        list(statuses),
    )
    age_df = run_query(
        f"""
        SELECT
            du.age_group,
            du.gender,
            COUNT(DISTINCT fs.user_key)::bigint AS customers,
            COUNT(DISTINCT fs.order_id)::bigint AS orders,
            COALESCE(SUM(fs.sale_price), 0)::float AS revenue,
            COALESCE(SUM(fs.profit), 0)::float AS profit
        FROM gold.fact_sales fs
        JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
        JOIN gold.dim_product dp ON dp.product_key = fs.product_key
        JOIN gold.dim_user du ON du.user_key = fs.user_key
        {where_sql} AND du.user_key <> -1
        GROUP BY du.age_group, du.gender
        ORDER BY du.age_group, du.gender
        """,
        params,
    )
    acq_df = run_query(
        f"""
        SELECT
            du.acquisition_source,
            COUNT(DISTINCT fs.user_key)::bigint AS customers,
            COUNT(DISTINCT fs.order_id)::bigint AS orders,
            COALESCE(SUM(fs.sale_price), 0)::float AS revenue,
            COALESCE(SUM(fs.profit), 0)::float AS profit
        FROM gold.fact_sales fs
        JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
        JOIN gold.dim_product dp ON dp.product_key = fs.product_key
        JOIN gold.dim_user du ON du.user_key = fs.user_key
        {where_sql} AND du.user_key <> -1
        GROUP BY du.acquisition_source
        ORDER BY revenue DESC
        """,
        params,
    )
    geo_df = run_query(
        f"""
        SELECT
            dl.country,
            COUNT(DISTINCT fs.user_key)::bigint AS customers,
            COUNT(DISTINCT fs.order_id)::bigint AS orders,
            COALESCE(SUM(fs.sale_price), 0)::float AS revenue,
            COALESCE(SUM(fs.profit), 0)::float AS profit
        FROM gold.fact_sales fs
        JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
        JOIN gold.dim_product dp ON dp.product_key = fs.product_key
        JOIN gold.dim_user du ON du.user_key = fs.user_key
        JOIN gold.dim_location dl ON dl.location_key = du.location_key
        {where_sql} AND dl.country <> 'Unknown'
        GROUP BY dl.country
        ORDER BY revenue DESC
        LIMIT 20
        """,
        params,
    )
    return age_df, acq_df, geo_df


@st.cache_data(ttl=180, show_spinner=False)
def get_bi_orders_and_inventory(
    start_date: date,
    end_date: date,
    departments: tuple[str, ...],
    categories: tuple[str, ...],
    brands: tuple[str, ...],
    statuses: tuple[str, ...],
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Compute filtered order-value distribution, fulfillment status, and inventory status."""
    where_sql, params = _build_bi_where(
        start_date,
        end_date,
        list(departments),
        list(categories),
        list(brands),
        list(statuses),
    )
    order_dist = run_query(
        f"""
        WITH per_order AS (
            SELECT
                fs.order_id,
                MIN(fs.status) AS status,
                COUNT(*) AS items,
                SUM(fs.sale_price)::float AS order_revenue,
                SUM(fs.profit)::float AS order_profit
            FROM gold.fact_sales fs
            JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
            JOIN gold.dim_product dp ON dp.product_key = fs.product_key
            {where_sql}
            GROUP BY fs.order_id
        )
        SELECT
            order_id,
            status,
            items::int AS items,
            order_revenue,
            order_profit
        FROM per_order
        LIMIT 8000
        """,
        params,
    )
    status_df = run_query(
        f"""
        SELECT
            fs.status,
            COUNT(DISTINCT fs.order_id)::bigint AS orders,
            COUNT(*)::bigint AS items,
            COALESCE(SUM(fs.sale_price), 0)::float AS revenue,
            COALESCE(SUM(fs.profit), 0)::float AS profit
        FROM gold.fact_sales fs
        JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
        JOIN gold.dim_product dp ON dp.product_key = fs.product_key
        {where_sql}
        GROUP BY fs.status
        ORDER BY orders DESC
        """,
        params,
    )
    inv_df = run_query(
        """
        SELECT
            distribution_center,
            department,
            SUM(total_items)::bigint AS total_items,
            SUM(sold_items)::bigint AS sold_items,
            SUM(in_stock_items)::bigint AS in_stock_items,
            ROUND(SUM(sold_items)::numeric / NULLIF(SUM(total_items), 0) * 100, 2)::float AS sold_pct,
            COALESCE(SUM(in_stock_cost), 0)::float AS in_stock_cost
        FROM gold.vw_inventory_status
        GROUP BY distribution_center, department
        ORDER BY total_items DESC
        """
    )
    return order_dist, status_df, inv_df
