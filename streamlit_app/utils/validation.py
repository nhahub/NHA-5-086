"""Input validation helpers matching existing ML notebook constraints."""

from __future__ import annotations

import math
from typing import Any


def validate_finite_number(
    value: Any,
    name: str,
    min_val: float | None = None,
    max_val: float | None = None,
    allow_none: bool = False,
) -> float | None:
    """Validate that a numeric input is finite and within optional bounds."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        if allow_none:
            return None
        raise ValueError(f"{name} is required.")

    try:
        num = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a valid number.") from exc

    if not math.isfinite(num):
        raise ValueError(f"{name} must be a finite number.")
    if min_val is not None and num < min_val:
        raise ValueError(f"{name} must be >= {min_val}.")
    if max_val is not None and num > max_val:
        raise ValueError(f"{name} must be <= {max_val}.")
    return num


def validate_churn_inputs(
    recency: int,
    total_orders: int,
    total_items: int,
    total_spent: float,
    avg_order_value: float | None,
    category_diversity: int,
    avg_purchase_gap: float | None,
    account_age: int,
) -> dict[str, float]:
    """Validate all 8 churn features matching models/Customer churn.ipynb."""
    r = validate_finite_number(recency, "Recency", min_val=0)
    orders = validate_finite_number(total_orders, "Total_Orders", min_val=1)
    items = validate_finite_number(total_items, "Total_Items", min_val=1)
    spent = validate_finite_number(total_spent, "Total_Spent", min_val=0.0)
    aov = (
        spent / orders
        if avg_order_value is None
        else validate_finite_number(avg_order_value, "Avg_Order_Value", min_val=0.0)
    )
    diversity = validate_finite_number(category_diversity, "Category_Diversity", min_val=1)
    gap = validate_finite_number(
        avg_purchase_gap,
        "Avg_Purchase_Gap",
        min_val=0.0,
        allow_none=True,
    )
    age = validate_finite_number(account_age, "Account_Age", min_val=0)

    return {
        "Recency": int(r),
        "Total_Orders": int(orders),
        "Total_Items": int(items),
        "Total_Spent": float(spent),
        "Avg_Order_Value": float(aov),
        "Category_Diversity": int(diversity),
        "Avg_Purchase_Gap": float("nan") if gap is None else float(gap),
        "Account_Age": int(age),
    }


def validate_forecast_inputs(
    revenue_lags: tuple[float, float, float],
    profit_lags: tuple[float, float, float],
    orders_lags: tuple[float, float, float],
    units_lags: tuple[float, float, float],
    month_number: int,
    quarter: int | None = None,
    rolling_means_override: dict[str, float | None] | None = None,
) -> dict[str, float | int]:
    """Validate all 18 forecasting features matching models/Ecommernce.ipynb."""
    row: dict[str, float | int] = {}
    specs = [
        ("Monthly_Revenue", revenue_lags, 0.0),
        ("Monthly_Profit", profit_lags, None),
        ("Monthly_Orders", orders_lags, 0.0),
        ("Monthly_Units_Sold", units_lags, 0.0),
    ]
    overrides = rolling_means_override or {}

    for metric, lags, min_v in specs:
        if len(lags) != 3:
            raise ValueError(f"{metric} requires exactly 3 lag values.")
        for idx, val in enumerate(lags, start=1):
            col = f"{metric}_Lag_{idx}"
            row[col] = float(validate_finite_number(val, col, min_val=min_v))

        rm_col = f"{metric}_Rolling_Mean_3"
        override_val = overrides.get(rm_col)
        if override_val is not None:
            row[rm_col] = float(validate_finite_number(override_val, rm_col, min_val=min_v))
        else:
            row[rm_col] = (
                row[f"{metric}_Lag_1"] + row[f"{metric}_Lag_2"] + row[f"{metric}_Lag_3"]
            ) / 3.0

    m_val = int(validate_finite_number(month_number, "Month_Number", min_val=1, max_val=12))
    auto_q = (m_val - 1) // 3 + 1
    q_val = (
        auto_q
        if quarter is None
        else int(validate_finite_number(quarter, "Quarter", min_val=1, max_val=4))
    )
    row["Month_Number"] = m_val
    row["Quarter"] = q_val
    return row


def validate_rfm_inputs(recency: float, frequency: float, monetary: float) -> dict[str, float]:
    """Validate RFM inputs for customer cluster assignment."""
    return {
        "Recency": float(validate_finite_number(recency, "Recency", min_val=0.0)),
        "Frequency": float(validate_finite_number(frequency, "Frequency", min_val=1.0)),
        "Monetary": float(validate_finite_number(monetary, "Monetary", min_val=0.0)),
    }
