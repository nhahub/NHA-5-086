"""Monthly Revenue & Profit Forecasting inference service using saved models."""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import sqlite3
from typing import Any

import joblib
import numpy as np
import pandas as pd
import skops.io as sio
import streamlit as st

from streamlit_app.services.database import run_query
from streamlit_app.utils.validation import validate_forecast_inputs

PROJECT_ROOT = Path(__file__).resolve().parents[2]

LR_REVENUE_PATH = (
    PROJECT_ROOT
    / "models/c:/Users/Ard Al Jood/OneDrive - Alexandria University/Desktop/Customer_Segmentation/notebooks/mlruns/2/models/m-9aef791c3c6c40aeb33372882e81307d/artifacts/model.skops"
)
RF_REVENUE_PATH = (
    PROJECT_ROOT
    / "models/mlruns/2/models/m-88b7e50270a040eab7524186a960b09d/artifacts/model.skops"
)
LR_PROFIT_PATH = PROJECT_ROOT / "models" / "exported" / "lr_profit.joblib"
RF_PROFIT_PATH = PROJECT_ROOT / "models" / "exported" / "rf_profit.joblib"
PROFIT_METADATA_PATH = PROJECT_ROOT / "models" / "exported" / "profit_models_metadata.json"
MLFLOW_DB_PATH = PROJECT_ROOT / "models" / "mlflow.db"

FORECAST_FEATURES = [
    "Monthly_Revenue_Lag_1",
    "Monthly_Revenue_Lag_2",
    "Monthly_Revenue_Lag_3",
    "Monthly_Profit_Lag_1",
    "Monthly_Profit_Lag_2",
    "Monthly_Profit_Lag_3",
    "Monthly_Orders_Lag_1",
    "Monthly_Orders_Lag_2",
    "Monthly_Orders_Lag_3",
    "Monthly_Units_Sold_Lag_1",
    "Monthly_Units_Sold_Lag_2",
    "Monthly_Units_Sold_Lag_3",
    "Monthly_Revenue_Rolling_Mean_3",
    "Monthly_Profit_Rolling_Mean_3",
    "Monthly_Orders_Rolling_Mean_3",
    "Monthly_Units_Sold_Rolling_Mean_3",
    "Month_Number",
    "Quarter",
]


@dataclass(frozen=True)
class ForecastPredictionResult:
    """Structured output containing all four forecasting predictions."""

    lr_revenue: float
    rf_revenue: float
    lr_profit: float
    rf_profit: float
    revenue_diff: float
    profit_diff: float
    input_df: pd.DataFrame


def _load_skops_model(path: Path):
    if not path.exists():
        raise FileNotFoundError(f"Saved model artifact not found at: {path}")
    untrusted = sio.get_untrusted_types(file=path)
    return sio.load(path, trusted=untrusted)


@st.cache_resource(show_spinner=False)
def load_forecast_models() -> dict[str, Any]:
    """Load all 4 pre-trained forecasting models without retraining."""
    lr_rev = _load_skops_model(LR_REVENUE_PATH)
    rf_rev = _load_skops_model(RF_REVENUE_PATH)
    if not LR_PROFIT_PATH.exists() or not RF_PROFIT_PATH.exists():
        raise FileNotFoundError(
            "Exported profit models not found. Run scripts/export_profit_models.py first."
        )
    lr_prof = joblib.load(LR_PROFIT_PATH)
    rf_prof = joblib.load(RF_PROFIT_PATH)
    return {
        "lr_revenue": lr_rev,
        "rf_revenue": rf_rev,
        "lr_profit": lr_prof,
        "rf_profit": rf_prof,
    }


def build_forecast_dataframe(validated_row: dict[str, float | int]) -> pd.DataFrame:
    """Construct an inference DataFrame with exact column order and dtypes from Ecommernce.ipynb."""
    input_df = pd.DataFrame([validated_row])[FORECAST_FEATURES]
    for col in FORECAST_FEATURES:
        if col in ("Month_Number", "Quarter"):
            input_df[col] = input_df[col].astype(np.int32)
        else:
            input_df[col] = input_df[col].astype(np.float64)
    return input_df


def predict_forecast(
    revenue_lags: tuple[float, float, float],
    profit_lags: tuple[float, float, float],
    orders_lags: tuple[float, float, float],
    units_lags: tuple[float, float, float],
    month_number: int,
    quarter: int | None = None,
    rolling_means_override: dict[str, float | None] | None = None,
) -> ForecastPredictionResult:
    """Validate 18 features and run inference across all 4 forecasting models."""
    validated = validate_forecast_inputs(
        revenue_lags=revenue_lags,
        profit_lags=profit_lags,
        orders_lags=orders_lags,
        units_lags=units_lags,
        month_number=month_number,
        quarter=quarter,
        rolling_means_override=rolling_means_override,
    )
    input_df = build_forecast_dataframe(validated)
    models = load_forecast_models()

    lr_rev_val = float(models["lr_revenue"].predict(input_df)[0])
    rf_rev_val = float(models["rf_revenue"].predict(input_df)[0])
    lr_prof_val = float(models["lr_profit"].predict(input_df)[0])
    rf_prof_val = float(models["rf_profit"].predict(input_df)[0])

    return ForecastPredictionResult(
        lr_revenue=lr_rev_val,
        rf_revenue=rf_rev_val,
        lr_profit=lr_prof_val,
        rf_profit=rf_prof_val,
        revenue_diff=lr_rev_val - rf_rev_val,
        profit_diff=lr_prof_val - rf_prof_val,
        input_df=input_df,
    )


@st.cache_data(ttl=300, show_spinner=False)
def get_forecast_backtest_and_history() -> tuple[pd.DataFrame, dict[str, Any]]:
    """Load real monthly Complete+Shipped series from Gold and run test-set evaluation on saved models."""
    monthly = run_query(
        """
        SELECT
            DATE_TRUNC('month', od.full_date)::date AS month_start,
            COALESCE(SUM(fs.sale_price), 0)::float AS "Monthly_Revenue",
            COALESCE(SUM(fs.sale_price - dp.cost), 0)::float AS "Monthly_Profit",
            COUNT(DISTINCT fs.order_id)::bigint AS "Monthly_Orders",
            COUNT(*)::bigint AS "Monthly_Units_Sold"
        FROM gold.fact_sales fs
        JOIN gold.dim_date od ON od.date_key = fs.order_date_key
        JOIN gold.dim_product dp ON dp.product_key = fs.product_key
        WHERE fs.status IN ('Complete', 'Shipped')
          AND fs.order_date_key <> -1
        GROUP BY DATE_TRUNC('month', od.full_date)
        ORDER BY 1
        """
    )
    monthly["Month"] = pd.to_datetime(monthly["month_start"])
    monthly_full = (
        monthly.drop(columns=["month_start"])
        .set_index("Month")
        .asfreq("MS", fill_value=0)
        .reset_index()
    )

    ml_data = (
        monthly_full[
            (monthly_full["Month"] > "2019-01-01") & (monthly_full["Month"] < "2022-06-01")
        ]
        .copy()
        .sort_values("Month")
        .reset_index(drop=True)
    )
    cols = ["Monthly_Revenue", "Monthly_Profit", "Monthly_Orders", "Monthly_Units_Sold"]
    for col in cols:
        for lag in range(1, 4):
            ml_data[f"{col}_Lag_{lag}"] = ml_data[col].shift(lag)
    for col in cols:
        ml_data[f"{col}_Rolling_Mean_3"] = ml_data[col].shift(1).rolling(window=3).mean()
    ml_data["Month_Number"] = ml_data["Month"].dt.month
    ml_data["Quarter"] = ml_data["Month"].dt.quarter
    ml_data = ml_data.dropna().reset_index(drop=True)

    X = ml_data[FORECAST_FEATURES].copy()
    for col in FORECAST_FEATURES:
        if col in ("Month_Number", "Quarter"):
            X[col] = X[col].astype(np.int32)
        else:
            X[col] = X[col].astype(np.float64)

    models = load_forecast_models()
    split_index = int(len(X) * 0.8)
    X_test = X.iloc[split_index:]

    eval_df = ml_data.iloc[split_index:].copy()
    eval_df["LR_Revenue_Pred"] = models["lr_revenue"].predict(X_test)
    eval_df["RF_Revenue_Pred"] = models["rf_revenue"].predict(X_test)
    eval_df["LR_Profit_Pred"] = models["lr_profit"].predict(X_test)
    eval_df["RF_Profit_Pred"] = models["rf_profit"].predict(X_test)

    rev_metrics: dict[str, dict[str, float]] = {}
    if MLFLOW_DB_PATH.exists():
        conn = sqlite3.connect(MLFLOW_DB_PATH)
        try:
            for key, run_id in [
                ("lr_revenue", "3531271e21714bafb13fda5c76a950aa"),
                ("rf_revenue", "386630a926d34f249739e54a8a00105d"),
            ]:
                rows = conn.execute(
                    "SELECT key, value FROM metrics WHERE run_uuid = ?", (run_id,)
                ).fetchall()
                rev_metrics[key] = {k: float(v) for k, v in rows}
        finally:
            conn.close()

    prof_metrics: dict[str, Any] = {}
    if PROFIT_METADATA_PATH.exists():
        prof_metrics = json.loads(PROFIT_METADATA_PATH.read_text())

    meta = {
        "total_months": int(len(ml_data)),
        "train_months": int(split_index),
        "test_months": int(len(X_test)),
        "revenue_metrics": rev_metrics,
        "profit_metrics": prof_metrics,
        "latest_full_months": ml_data.tail(6),
    }
    return eval_df, meta
