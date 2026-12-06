"""One-time exporter for the unpersisted profit forecasting models from models/Ecommernce.ipynb.

`models/Ecommernce.ipynb` logged the revenue forecasting models (`lr_revenue`,
`rf_revenue`) to MLflow, while `lr_profit` and `rf_profit` remained in notebook
memory. This script reproduces the exact notebook feature engineering and 80/20
chronological train/test split from `load_ml_datasets()`, verifies that the
revenue models match the saved MLflow artifacts, and serializes `lr_profit`
and `rf_profit` with joblib so the Streamlit app performs pure inference without
retraining at startup or prediction time.
"""

from __future__ import annotations

import json
from pathlib import Path
import sys

import joblib
import numpy as np
import pandas as pd
import skops.io as sio
from sklearn.ensemble import RandomForestRegressor
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from depi_project.etl.gold import load_ml_datasets  # noqa: E402

EXPORT_DIR = PROJECT_ROOT / "models" / "exported"
SAVED_LR_REV_PATH = (
    PROJECT_ROOT
    / "models/c:/Users/Ard Al Jood/OneDrive - Alexandria University/Desktop/Customer_Segmentation/notebooks/mlruns/2/models/m-9aef791c3c6c40aeb33372882e81307d/artifacts/model.skops"
)
SAVED_RF_REV_PATH = (
    PROJECT_ROOT
    / "models/mlruns/2/models/m-88b7e50270a040eab7524186a960b09d/artifacts/model.skops"
)

FEATURES = [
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


def _load_skops(path: Path):
    untrusted = sio.get_untrusted_types(file=path)
    return sio.load(path, trusted=untrusted)


def build_monthly_ml_dataset() -> pd.DataFrame:
    """Reproduce exact monthly dataset construction from models/Ecommernce.ipynb."""
    _, orders, order_items, products = load_ml_datasets()
    df = order_items.merge(
        orders[["order_id", "created_at"]],
        on="order_id",
        how="inner",
        validate="many_to_one",
    ).merge(
        products[["id", "cost"]],
        left_on="product_id",
        right_on="id",
        how="left",
        validate="many_to_one",
    )

    df = df[df["status"].isin(["Complete", "Shipped"])].copy()
    df["Revenue"] = df["sale_price"]
    df["Profit"] = df["sale_price"] - df["cost"]
    df["Month"] = df["created_at"].dt.tz_convert(None).dt.to_period("M").dt.to_timestamp()

    monthly_data = (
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
    )

    ml_data = (
        monthly_data[
            (monthly_data["Month"] > "2019-01-01") & (monthly_data["Month"] < "2022-06-01")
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
    return ml_data.dropna().reset_index(drop=True)


def main() -> None:
    ml_data = build_monthly_ml_dataset()
    X = ml_data[FEATURES]
    y_rev = ml_data["Monthly_Revenue"]
    y_prof = ml_data["Monthly_Profit"]

    split_index = int(len(X) * 0.8)
    X_train, X_test = X.iloc[:split_index], X.iloc[split_index:]
    y_rev_train = y_rev.iloc[:split_index]
    y_prof_train, y_prof_test = y_prof.iloc[:split_index], y_prof.iloc[split_index:]

    # Verify exact parity with persisted MLflow revenue models
    lr_rev_check = LinearRegression().fit(X_train, y_rev_train)
    rf_rev_check = RandomForestRegressor(n_estimators=100, random_state=42).fit(
        X_train, y_rev_train
    )
    saved_lr_rev = _load_skops(SAVED_LR_REV_PATH)
    saved_rf_rev = _load_skops(SAVED_RF_REV_PATH)

    assert np.allclose(lr_rev_check.predict(X_test), saved_lr_rev.predict(X_test)), (
        "LR revenue parity check failed"
    )
    assert np.allclose(rf_rev_check.predict(X_test), saved_rf_rev.predict(X_test)), (
        "RF revenue parity check failed"
    )

    # Fit exact notebook profit models and export
    lr_profit = LinearRegression().fit(X_train, y_prof_train)
    rf_profit = RandomForestRegressor(n_estimators=100, random_state=42).fit(
        X_train, y_prof_train
    )

    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    lr_prof_path = EXPORT_DIR / "lr_profit.joblib"
    rf_prof_path = EXPORT_DIR / "rf_profit.joblib"
    joblib.dump(lr_profit, lr_prof_path)
    joblib.dump(rf_profit, rf_prof_path)

    lr_pred = lr_profit.predict(X_test)
    rf_pred = rf_profit.predict(X_test)
    metrics = {
        "train_rows": int(len(X_train)),
        "test_rows": int(len(X_test)),
        "lr_profit": {
            "MAE": float(mean_absolute_error(y_prof_test, lr_pred)),
            "RMSE": float(np.sqrt(mean_squared_error(y_prof_test, lr_pred))),
            "R2": float(r2_score(y_prof_test, lr_pred)),
        },
        "rf_profit": {
            "MAE": float(mean_absolute_error(y_prof_test, rf_pred)),
            "RMSE": float(np.sqrt(mean_squared_error(y_prof_test, rf_pred))),
            "R2": float(r2_score(y_prof_test, rf_pred)),
        },
    }
    (EXPORT_DIR / "profit_models_metadata.json").write_text(json.dumps(metrics, indent=2))
    print("Exported profit models successfully:")
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    main()
