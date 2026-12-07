"""Airflow-compatible ML training verification and batch inference runner.

Reuses the existing Gold schema data loader (`depi_project.etl.gold.load_ml_datasets`),
the saved MLflow/joblib model artifacts under `models/`, and the existing profit model
exporter (`scripts/export_profit_models.py`) without altering model algorithms or
overwriting existing pre-trained artifacts on normal DAG runs.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import pickle
import sys
from typing import Any

from dotenv import load_dotenv
import joblib
import numpy as np
import pandas as pd
import skops.io as sio

from depi_project.etl.gold import load_ml_datasets

PROJECT_ROOT = Path(__file__).resolve().parents[3]

CHURN_MODEL_PATH = PROJECT_ROOT / "models" / "exported" / "lr_churn.joblib"
CHURN_METADATA_PATH = PROJECT_ROOT / "models" / "exported" / "churn_model_metadata.json"
SEGMENTATION_MODEL_PATH = (
    PROJECT_ROOT
    / "models/c:/Users/Ard Al Jood/OneDrive - Alexandria University/Desktop/Customer_Segmentation/notebooks/mlruns/1/models/m-083634a00aae48b6bf856d89b5332870/artifacts/model.skops"
)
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
DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "reports" / "ml_predictions"

def get_churn_threshold(metadata_path: Path = CHURN_METADATA_PATH) -> float:
    """Load the validation-derived churn decision threshold from model metadata."""
    if metadata_path.exists():
        meta = json.loads(metadata_path.read_text(encoding="utf-8"))
        if "decision_threshold" in meta:
            return float(meta["decision_threshold"])
    return 0.476


CHURN_THRESHOLD = get_churn_threshold()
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
RFM_FEATURES = ["Recency", "Frequency", "Monetary"]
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


def load_skops_model(path: Path):
    """Load a persisted skops model artifact from disk."""
    if not path.exists():
        raise FileNotFoundError(f"Saved model artifact not found at: {path}")
    untrusted = sio.get_untrusted_types(file=path)
    return sio.load(path, trusted=untrusted)


def _load_churn_model(path: Path = CHURN_MODEL_PATH):
    if not path.exists():
        raise FileNotFoundError(f"Saved Customer Churn model artifact not found at: {path}")
    if path.suffix == ".joblib":
        return joblib.load(path)
    with open(path, "rb") as f:
        return pickle.load(f)


def _run_profit_exporter() -> None:
    """Invoke the existing scripts/export_profit_models.py exporter."""
    if str(PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(PROJECT_ROOT))
    from scripts.export_profit_models import main as export_profit_models_main

    export_profit_models_main()


def ensure_ml_models(force_retrain: bool = False) -> dict[str, Any]:
    """Verify saved ML artifacts exist and avoid unnecessary retraining on DAG runs.

    Core MLflow artifacts (churn, segmentation, revenue forecasting) are pre-trained and
    preserved. Profit forecasting artifacts (`models/exported/*.joblib`) are only exported
    via `scripts/export_profit_models.py` when missing or when `force_retrain=True`.
    """
    load_dotenv(PROJECT_ROOT / ".env", override=False)

    core_artifacts = {
        "churn_model": CHURN_MODEL_PATH,
        "segmentation_model": SEGMENTATION_MODEL_PATH,
        "lr_revenue": LR_REVENUE_PATH,
        "rf_revenue": RF_REVENUE_PATH,
    }
    missing_core = [name for name, p in core_artifacts.items() if not p.exists()]
    if missing_core:
        raise FileNotFoundError(
            f"Required pre-trained MLflow model artifact(s) missing: {missing_core}"
        )

    exported_artifacts = {
        "lr_profit": LR_PROFIT_PATH,
        "rf_profit": RF_PROFIT_PATH,
        "profit_metadata": PROFIT_METADATA_PATH,
    }
    missing_exported = [name for name, p in exported_artifacts.items() if not p.exists()]

    if force_retrain or missing_exported:
        reason = "force_retrain=True" if force_retrain else f"missing={missing_exported}"
        print(f"[ml_ensure_models] Running scripts/export_profit_models.py ({reason})")
        _run_profit_exporter()
        retrained = True
    else:
        print(
            "[ml_ensure_models] All pre-trained ML artifacts already exist; "
            "skipping retraining."
        )
        retrained = False

    return {
        "retrained": retrained,
        "missing_exported_before": missing_exported,
        "artifacts_verified": list(core_artifacts) + list(exported_artifacts),
    }


def _build_churn_features(
    users: pd.DataFrame,
    orders: pd.DataFrame,
    order_items: pd.DataFrame,
    products: pd.DataFrame,
) -> pd.DataFrame:
    """Build exact 8 churn features matching models/Customer churn.ipynb from Gold data."""
    valid = orders[orders["status"].isin(["Complete", "Shipped"])].copy()
    snapshot_date = valid["created_at"].max() + pd.Timedelta(days=1)

    items = (
        order_items[["order_id", "user_id", "product_id", "sale_price"]]
        .merge(valid[["order_id"]], on="order_id", how="inner")
        .merge(products[["id", "category"]], left_on="product_id", right_on="id", how="left")
    )

    order_feats = valid.groupby("user_id").agg(
        Total_Orders=("order_id", "nunique"),
        Last_Order=("created_at", "max"),
    )
    item_feats = items.groupby("user_id").agg(
        Total_Items=("product_id", "size"),
        Total_Spent=("sale_price", "sum"),
        Category_Diversity=("category", "nunique"),
    )

    gaps = valid.sort_values(["user_id", "created_at"]).copy()
    gaps["gap"] = gaps.groupby("user_id")["created_at"].diff().dt.days
    avg_gap = gaps.groupby("user_id")["gap"].mean().rename("Avg_Purchase_Gap")

    feats = order_feats.join(item_feats).join(avg_gap)
    feats["Avg_Order_Value"] = feats["Total_Spent"] / feats["Total_Orders"]
    feats["Recency"] = (snapshot_date - feats["Last_Order"]).dt.days

    account = users.set_index("id")["created_at"]
    feats["Account_Age"] = (snapshot_date - account.reindex(feats.index)).dt.days

    return feats.reset_index()[["user_id", *CHURN_FEATURES]]


def build_monthly_series(
    orders: pd.DataFrame,
    order_items: pd.DataFrame,
    products: pd.DataFrame,
) -> pd.DataFrame:
    """Build monthly Complete+Shipped revenue/profit series matching Ecommernce.ipynb."""
    df = (
        order_items.merge(
            orders[["order_id", "created_at"]],
            on="order_id",
            how="inner",
            validate="many_to_one",
        )
        .merge(
            products[["id", "cost"]],
            left_on="product_id",
            right_on="id",
            how="left",
            validate="many_to_one",
        )
    )
    df = df[df["status"].isin(["Complete", "Shipped"])].copy()
    df["Revenue"] = df["sale_price"]
    df["Profit"] = df["sale_price"] - df["cost"]
    df["Month"] = df["created_at"].dt.tz_convert(None).dt.to_period("M").dt.to_timestamp()

    return (
        df.groupby("Month")
        .agg(
            Monthly_Revenue=("Revenue", "sum"),
            Monthly_Profit=("Profit", "sum"),
            Monthly_Orders=("order_id", "nunique"),
            Monthly_Units_Sold=("id_x", "count"),
        )
        .reset_index()
        .set_index("Month")
        .asfreq("MS", fill_value=0)
        .reset_index()
        .sort_values("Month")
        .reset_index(drop=True)
    )


def add_forecast_lag_features(df: pd.DataFrame) -> pd.DataFrame:
    """Add 1..3 month lags, 3-month rolling means, Month_Number, and Quarter."""
    out = df.copy()
    cols = ["Monthly_Revenue", "Monthly_Profit", "Monthly_Orders", "Monthly_Units_Sold"]
    for col in cols:
        for lag in range(1, 4):
            out[f"{col}_Lag_{lag}"] = out[col].shift(lag)
    for col in cols:
        out[f"{col}_Rolling_Mean_3"] = out[col].shift(1).rolling(window=3).mean()
    out["Month_Number"] = out["Month"].dt.month.astype(np.int32)
    out["Quarter"] = out["Month"].dt.quarter.astype(np.int32)
    return out


def build_forecast_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Select and cast the 18 forecasting feature columns with exact model dtypes."""
    X = df[FORECAST_FEATURES].copy()
    for col in FORECAST_FEATURES:
        if col in ("Month_Number", "Quarter"):
            X[col] = X[col].astype(np.int32)
        else:
            X[col] = X[col].astype(np.float64)
    return X


def _build_rfm_features(orders: pd.DataFrame, order_items: pd.DataFrame) -> pd.DataFrame:
    """Build Complete-order RFM features matching models/Customer_Segmentation.ipynb."""
    completed_orders = orders[orders["status"] == "Complete"].copy()
    completed_data = completed_orders.merge(
        order_items[["order_id", "sale_price"]],
        on="order_id",
        how="inner",
    )
    snapshot_date = orders["created_at"].max() + pd.Timedelta(days=1)
    return (
        completed_data.groupby("user_id")
        .agg(
            Recency=("created_at", lambda x: (snapshot_date - x.max()).days),
            Frequency=("order_id", "nunique"),
            Monetary=("sale_price", "sum"),
        )
        .reset_index()
    )


def run_ml_predictions(output_dir: Path | None = None) -> dict[str, Any]:
    """Run batch inference across Churn, Forecasting, and Segmentation using Gold data."""
    load_dotenv(PROJECT_ROOT / ".env", override=False)
    ensure_ml_models(force_retrain=False)

    out_dir = Path(output_dir) if output_dir is not None else DEFAULT_OUTPUT_DIR
    out_dir.mkdir(parents=True, exist_ok=True)

    users, orders, order_items, products = load_ml_datasets()

    # 1. Customer Churn batch inference
    churn_df = _build_churn_features(users, orders, order_items, products)
    churn_model = _load_churn_model()
    threshold = get_churn_threshold()
    churn_probs = churn_model.predict_proba(churn_df[CHURN_FEATURES])[:, 1]
    churn_df["churn_probability"] = churn_probs
    churn_df["predicted_churn"] = (churn_probs >= threshold).astype(int)
    churn_out = out_dir / "churn_predictions.parquet"
    churn_df.to_parquet(churn_out, index=False)

    # 2. Monthly Revenue & Profit Forecasting (backtest + next-month forecast)
    monthly_full = build_monthly_series(orders, order_items, products)
    ml_data = (
        monthly_full[
            (monthly_full["Month"] > "2019-01-01") & (monthly_full["Month"] < "2022-06-01")
        ]
        .copy()
        .reset_index(drop=True)
    )
    ml_data = add_forecast_lag_features(ml_data).dropna().reset_index(drop=True)

    lr_rev = load_skops_model(LR_REVENUE_PATH)
    rf_rev = load_skops_model(RF_REVENUE_PATH)
    lr_prof = joblib.load(LR_PROFIT_PATH)
    rf_prof = joblib.load(RF_PROFIT_PATH)

    split_index = int(len(ml_data) * 0.8)
    eval_df = ml_data.iloc[split_index:].copy()
    X_eval = build_forecast_dataframe(eval_df)
    eval_df["lr_revenue_pred"] = lr_rev.predict(X_eval)
    eval_df["rf_revenue_pred"] = rf_rev.predict(X_eval)
    eval_df["lr_profit_pred"] = lr_prof.predict(X_eval)
    eval_df["rf_profit_pred"] = rf_prof.predict(X_eval)

    # Next month forecast from latest 3 full months (< latest incomplete month if needed)
    complete_months = monthly_full[monthly_full["Month"] < "2022-06-01"].copy()
    if len(complete_months) < 3:
        complete_months = monthly_full.copy()
    next_month = complete_months["Month"].max() + pd.DateOffset(months=1)
    placeholder = pd.DataFrame(
        [
            {
                "Month": next_month,
                "Monthly_Revenue": np.nan,
                "Monthly_Profit": np.nan,
                "Monthly_Orders": np.nan,
                "Monthly_Units_Sold": np.nan,
            }
        ]
    )
    with_next = add_forecast_lag_features(
        pd.concat([complete_months.tail(3), placeholder], ignore_index=True)
    )
    next_row = with_next.iloc[[-1]].copy()
    X_next = build_forecast_dataframe(next_row)
    next_forecast = {
        "target_month": next_month.strftime("%Y-%m"),
        "lr_revenue_pred": float(lr_rev.predict(X_next)[0]),
        "rf_revenue_pred": float(rf_rev.predict(X_next)[0]),
        "lr_profit_pred": float(lr_prof.predict(X_next)[0]),
        "rf_profit_pred": float(rf_prof.predict(X_next)[0]),
    }

    forecast_out = out_dir / "forecast_backtest.parquet"
    eval_df[
        [
            "Month",
            "Monthly_Revenue",
            "Monthly_Profit",
            "lr_revenue_pred",
            "rf_revenue_pred",
            "lr_profit_pred",
            "rf_profit_pred",
        ]
    ].to_parquet(forecast_out, index=False)

    # 3. Customer Segmentation batch inference
    rfm_df = _build_rfm_features(orders, order_items)
    seg_pipe = load_skops_model(SEGMENTATION_MODEL_PATH)
    rfm_df["cluster_id"] = seg_pipe.predict(rfm_df[RFM_FEATURES])
    seg_out = out_dir / "segmentation_predictions.parquet"
    rfm_df.to_parquet(seg_out, index=False)

    cluster_counts = {
        str(int(k)): int(v)
        for k, v in rfm_df["cluster_id"].value_counts().sort_index().items()
    }

    summary = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "gold_row_counts": {
            "users": int(len(users)),
            "orders": int(len(orders)),
            "order_items": int(len(order_items)),
            "products": int(len(products)),
        },
        "churn": {
            "customers_scored": int(len(churn_df)),
            "predicted_churned": int(churn_df["predicted_churn"].sum()),
            "predicted_churn_rate": float(churn_df["predicted_churn"].mean()),
            "threshold": threshold,
            "output_path": str(churn_out),
        },
        "forecasting": {
            "backtest_months": int(len(eval_df)),
            "next_month_forecast": next_forecast,
            "output_path": str(forecast_out),
        },
        "segmentation": {
            "customers_segmented": int(len(rfm_df)),
            "cluster_counts": cluster_counts,
            "output_path": str(seg_out),
        },
    }
    summary_path = out_dir / "latest_ml_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    return summary


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="DEPI ML pipeline runner")
    sub = parser.add_subparsers(dest="command", required=True)

    p_ensure = sub.add_parser("ensure", help="Verify/export ML models without unnecessary retraining")
    p_ensure.add_argument("--force-retrain", action="store_true")

    p_predict = sub.add_parser("predict", help="Run batch ML predictions from Gold warehouse")
    p_predict.add_argument("--output-dir", type=Path, default=None)

    args = parser.parse_args(argv)
    if args.command == "ensure":
        res = ensure_ml_models(force_retrain=args.force_retrain)
        print(json.dumps(res, indent=2))
    elif args.command == "predict":
        run_ml_predictions(output_dir=args.output_dir)


if __name__ == "__main__":
    main()
