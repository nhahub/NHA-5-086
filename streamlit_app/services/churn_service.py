"""Customer Churn Classification inference service using the saved MLflow Logistic Regression pipeline."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import pickle
import sqlite3
from typing import Any

import pandas as pd
import streamlit as st

from streamlit_app.services.database import run_query
from streamlit_app.utils.validation import validate_churn_inputs

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CHURN_MODEL_PATH = (
    PROJECT_ROOT
    / "models/c:/Users/Ard Al Jood/OneDrive - Alexandria University/Desktop/Customer_Segmentation/notebooks/mlruns/4/models/m-90bf6a3baec64e349e141af4d3223bd3/artifacts/model.pkl"
)
MLFLOW_DB_PATH = PROJECT_ROOT / "models" / "mlflow.db"
CHURN_RUN_ID = "2bd7d7551cea428a9b4e7201b97be77c"

CHURN_FEATURES = [
    "Recency",
    "Total_Orders",
    "Total_Items",
    "Total_Spent",
    "Avg_Order_Value",
    "Category_Diversity",
    "Avg_Purchase_Gap",
    "Account_Age",
]

# Preserved decision threshold specified for Customer Churn Intelligence
CHURN_THRESHOLD = 0.491


@dataclass(frozen=True)
class ChurnPredictionResult:
    """Structured inference result for customer churn prediction."""

    predicted_class: int
    predicted_label: str
    churn_probability: float
    active_probability: float
    threshold: float
    input_df: pd.DataFrame


@st.cache_resource(show_spinner=False)
def load_churn_model():
    """Load the persisted Logistic Regression pipeline without retraining."""
    if not CHURN_MODEL_PATH.exists():
        raise FileNotFoundError(
            f"Saved Customer Churn model artifact not found at: {CHURN_MODEL_PATH}"
        )
    with open(CHURN_MODEL_PATH, "rb") as f:
        return pickle.load(f)


@st.cache_data(ttl=600, show_spinner=False)
def get_churn_model_metadata() -> dict[str, Any]:
    """Read logged evaluation metrics and model metadata from models/mlflow.db."""
    mlflow_metrics: dict[str, float] = {}
    if MLFLOW_DB_PATH.exists():
        conn = sqlite3.connect(MLFLOW_DB_PATH)
        try:
            rows = conn.execute(
                "SELECT key, value FROM metrics WHERE run_uuid = ?",
                (CHURN_RUN_ID,),
            ).fetchall()
            mlflow_metrics = {k: float(v) for k, v in rows}
        finally:
            conn.close()

    return {
        "model_name": "Logistic Regression Pipeline",
        "pipeline_steps": [
            "SimpleImputer(strategy='median', add_indicator=True)",
            "StandardScaler()",
            "LogisticRegression(max_iter=1000, class_weight='balanced')",
        ],
        "threshold": CHURN_THRESHOLD,
        "notebook_threshold_note": (
            "Configured production threshold is 0.491 (latest notebook cell re-run on Gold printed 0.501)."
        ),
        "features": list(CHURN_FEATURES),
        "artifact_path": str(CHURN_MODEL_PATH.relative_to(PROJECT_ROOT)),
        "mlflow_run_id": CHURN_RUN_ID,
        "mlflow_metrics": mlflow_metrics,
        "notebook_eval": {
            "roc_auc": 0.5962,
            "pr_auc": 0.8343,
            "balanced_accuracy": 0.5670,
            "train_customers": 19696,
            "base_churn_rate": 0.786,
        },
    }


def predict_churn(
    recency: int,
    total_orders: int,
    total_items: int,
    total_spent: float,
    avg_order_value: float | None,
    category_diversity: int,
    avg_purchase_gap: float | None,
    account_age: int,
) -> ChurnPredictionResult:
    """Validate inputs and execute inference using the exact saved pipeline and threshold."""
    validated = validate_churn_inputs(
        recency=recency,
        total_orders=total_orders,
        total_items=total_items,
        total_spent=total_spent,
        avg_order_value=avg_order_value,
        category_diversity=category_diversity,
        avg_purchase_gap=avg_purchase_gap,
        account_age=account_age,
    )
    input_df = pd.DataFrame([validated])[CHURN_FEATURES]
    model = load_churn_model()
    churn_prob = float(model.predict_proba(input_df)[0, 1])
    pred = int(churn_prob >= CHURN_THRESHOLD)
    label = "CHURNED" if pred == 1 else "ACTIVE"
    return ChurnPredictionResult(
        predicted_class=pred,
        predicted_label=label,
        churn_probability=churn_prob,
        active_probability=1.0 - churn_prob,
        threshold=CHURN_THRESHOLD,
        input_df=input_df,
    )


@st.cache_data(ttl=300, show_spinner=False)
def load_sample_customers_for_churn(limit: int = 30) -> pd.DataFrame:
    """Fetch real Gold customer feature vectors (snapshot 2021-06-01) for quick testing."""
    return run_query(
        """
        WITH valid_orders AS (
            SELECT
                fs.order_id,
                du.user_id,
                du.full_name,
                od.full_date AS order_date,
                cd.full_date AS signup_date,
                dp.category,
                fs.sale_price
            FROM gold.fact_sales fs
            JOIN gold.dim_user du ON du.user_key = fs.user_key
            JOIN gold.dim_date od ON od.date_key = fs.order_date_key
            LEFT JOIN gold.dim_date cd ON cd.date_key = du.created_date_key
            LEFT JOIN gold.dim_product dp ON dp.product_key = fs.product_key
            WHERE fs.status IN ('Complete', 'Shipped')
              AND du.user_key <> -1
              AND od.full_date < DATE '2021-06-01'
        ),
        order_dates AS (
            SELECT DISTINCT user_id, order_id, order_date
            FROM valid_orders
        ),
        gaps AS (
            SELECT
                user_id,
                AVG(order_date - prev_date)::float AS avg_purchase_gap
            FROM (
                SELECT
                    user_id,
                    order_date,
                    LAG(order_date) OVER (PARTITION BY user_id ORDER BY order_date, order_id) AS prev_date
                FROM order_dates
            ) t
            WHERE prev_date IS NOT NULL
            GROUP BY user_id
        ),
        agg AS (
            SELECT
                v.user_id,
                MAX(v.full_name) AS full_name,
                (DATE '2021-06-01' - MAX(v.order_date))::int AS "Recency",
                COUNT(DISTINCT v.order_id)::int AS "Total_Orders",
                COUNT(*)::int AS "Total_Items",
                ROUND(SUM(v.sale_price), 2)::float AS "Total_Spent",
                ROUND(SUM(v.sale_price) / NULLIF(COUNT(DISTINCT v.order_id), 0), 2)::float AS "Avg_Order_Value",
                COUNT(DISTINCT v.category)::int AS "Category_Diversity",
                (DATE '2021-06-01' - MIN(v.signup_date))::int AS "Account_Age"
            FROM valid_orders v
            GROUP BY v.user_id
        )
        SELECT
            a.user_id,
            a.full_name,
            a."Recency",
            a."Total_Orders",
            a."Total_Items",
            a."Total_Spent",
            a."Avg_Order_Value",
            a."Category_Diversity",
            ROUND(g.avg_purchase_gap::numeric, 2)::float AS "Avg_Purchase_Gap",
            a."Account_Age"
        FROM agg a
        LEFT JOIN gaps g ON g.user_id = a.user_id
        ORDER BY a."Total_Orders" DESC, a."Total_Spent" DESC
        LIMIT :limit
        """,
        {"limit": int(limit)},
    )
