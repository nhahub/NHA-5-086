"""Train, validate, and export the fixed Logistic Regression churn pipeline.

Fixes the preprocessing multicollinearity issue in ``models/Customer churn.ipynb``
where ``SimpleImputer(add_indicator=True)`` added a redundant missingness flag for
``Avg_Purchase_Gap`` (r = -0.939 with ``Total_Orders``), inverting the
``Total_Orders`` coefficient to +0.2658 and forcing repeat customers to be
predicted as CHURNED.

Preserves original labels, uses the exact 8-feature order expected by inference,
selects the decision threshold via Youden's J on 5-fold out-of-fold validation
probabilities on ``X_train``, and evaluates on the held-out 20% test split.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sys

import joblib
import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    accuracy_score,
    average_precision_score,
    balanced_accuracy_score,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
    roc_curve,
)
from sklearn.model_selection import StratifiedKFold, cross_val_predict, cross_validate, train_test_split
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from depi_project.etl.gold import load_ml_datasets  # noqa: E402

SNAPSHOT = pd.Timestamp("2021-06-01", tz="UTC")
END = SNAPSHOT + pd.Timedelta(days=365)
VALID_STATUS = ["Complete", "Shipped"]
RANDOM_STATE = 42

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

EXPORT_DIR = PROJECT_ROOT / "models" / "exported"
LR_CHURN_PATH = EXPORT_DIR / "lr_churn.joblib"
CHURN_METADATA_PATH = EXPORT_DIR / "churn_model_metadata.json"


def build_churn_training_dataset() -> pd.DataFrame:
    """Build the 2021-06-01 customer cohort with deterministic user ordering."""
    users, orders, order_items, products = load_ml_datasets()

    valid = orders[orders["status"].isin(VALID_STATUS)]
    history = valid[valid["created_at"] < SNAPSHOT]
    future = valid[(valid["created_at"] >= SNAPSHOT) & (valid["created_at"] < END)]

    data = pd.DataFrame({"user_id": sorted(history["user_id"].unique())})
    data["Churn"] = (~data["user_id"].isin(future["user_id"])).astype(int)

    items = (
        order_items[["order_id", "user_id", "product_id", "sale_price"]]
        .merge(history[["order_id"]], on="order_id")
        .merge(products[["id", "category"]], left_on="product_id", right_on="id", how="left")
    )

    order_feats = history.groupby("user_id").agg(
        Total_Orders=("order_id", "nunique"),
        Last_Order=("created_at", "max"),
    )
    item_feats = items.groupby("user_id").agg(
        Total_Items=("product_id", "size"),
        Total_Spent=("sale_price", "sum"),
        Category_Diversity=("category", "nunique"),
    )

    gaps = history.sort_values(["user_id", "created_at"]).assign(
        gap=lambda d: d.groupby("user_id")["created_at"].diff().dt.days
    )
    avg_gap = gaps.groupby("user_id")["gap"].mean().rename("Avg_Purchase_Gap")

    feats = order_feats.join(item_feats).join(avg_gap)
    feats["Avg_Order_Value"] = feats["Total_Spent"] / feats["Total_Orders"]
    feats["Recency"] = (SNAPSHOT - feats["Last_Order"]).dt.days

    account = users.set_index("id")["created_at"]
    feats["Account_Age"] = (SNAPSHOT - account.reindex(feats.index)).dt.days

    return data.merge(feats[CHURN_FEATURES], left_on="user_id", right_index=True, how="left")


def main() -> None:
    data = build_churn_training_dataset()
    X = data[CHURN_FEATURES]
    y = data["Churn"]

    X_train, X_test, y_train, y_test = train_test_split(
        X,
        y,
        test_size=0.2,
        stratify=y,
        random_state=RANDOM_STATE,
    )

    pipeline = make_pipeline(
        SimpleImputer(strategy="median", add_indicator=False),
        StandardScaler(),
        LogisticRegression(max_iter=1000, class_weight="balanced", random_state=RANDOM_STATE),
    )

    cv = StratifiedKFold(n_splits=5, shuffle=True, random_state=RANDOM_STATE)
    cv_scores = cross_validate(
        pipeline,
        X_train,
        y_train,
        cv=cv,
        scoring=["roc_auc", "average_precision", "balanced_accuracy"],
    )

    oof_probs = cross_val_predict(
        pipeline,
        X_train,
        y_train,
        cv=cv,
        method="predict_proba",
    )[:, 1]
    fpr, tpr, thresholds = roc_curve(y_train, oof_probs)
    decision_threshold = round(float(thresholds[np.argmax(tpr - fpr)]), 3)

    pipeline.fit(X_train, y_train)
    test_probs = pipeline.predict_proba(X_test)[:, 1]
    test_preds = (test_probs >= decision_threshold).astype(int)
    cm = confusion_matrix(y_test, test_preds)

    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    joblib.dump(pipeline, LR_CHURN_PATH)

    lr_step = pipeline.named_steps["logisticregression"]
    scaler_step = pipeline.named_steps["standardscaler"]
    imputer_step = pipeline.named_steps["simpleimputer"]

    metadata = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "model_name": "Logistic Regression Pipeline",
        "snapshot_date": SNAPSHOT.date().isoformat(),
        "label_window_days": 365,
        "features": CHURN_FEATURES,
        "pipeline_steps": [
            "SimpleImputer(strategy='median', add_indicator=False)",
            "StandardScaler()",
            "LogisticRegression(max_iter=1000, class_weight='balanced', random_state=42)",
        ],
        "decision_threshold": decision_threshold,
        "threshold_method": "Youden's J (argmax(TPR - FPR)) on 5-fold OOF validation probabilities",
        "dataset": {
            "total_customers": int(len(data)),
            "train_customers": int(len(X_train)),
            "test_customers": int(len(X_test)),
            "churned_count": int(y.sum()),
            "active_count": int((1 - y).sum()),
            "base_churn_rate": float(y.mean()),
            "missing_avg_purchase_gap": int(data["Avg_Purchase_Gap"].isna().sum()),
        },
        "cv_metrics": {
            "roc_auc_mean": float(cv_scores["test_roc_auc"].mean()),
            "roc_auc_std": float(cv_scores["test_roc_auc"].std()),
            "pr_auc_mean": float(cv_scores["test_average_precision"].mean()),
            "balanced_accuracy_mean": float(cv_scores["test_balanced_accuracy"].mean()),
        },
        "test_metrics": {
            "accuracy": float(accuracy_score(y_test, test_preds)),
            "balanced_accuracy": float(balanced_accuracy_score(y_test, test_preds)),
            "precision": float(precision_score(y_test, test_preds, zero_division=0)),
            "recall": float(recall_score(y_test, test_preds, zero_division=0)),
            "f1_score": float(f1_score(y_test, test_preds, zero_division=0)),
            "precision_active": float(precision_score(y_test, test_preds, pos_label=0, zero_division=0)),
            "recall_active": float(recall_score(y_test, test_preds, pos_label=0, zero_division=0)),
            "f1_active": float(f1_score(y_test, test_preds, pos_label=0, zero_division=0)),
            "roc_auc": float(roc_auc_score(y_test, test_probs)),
            "pr_auc": float(average_precision_score(y_test, test_probs)),
            "predicted_churned": int(test_preds.sum()),
            "predicted_active": int((1 - test_preds).sum()),
            "predicted_churn_rate": float(test_preds.mean()),
            "prob_min": float(test_probs.min()),
            "prob_max": float(test_probs.max()),
            "prob_mean": float(test_probs.mean()),
            "prob_median": float(np.median(test_probs)),
            "confusion_matrix": cm.tolist(),
        },
        "preprocessing": {
            "imputer_medians": dict(zip(CHURN_FEATURES, [float(v) for v in imputer_step.statistics_])),
            "scaler_means": dict(zip(CHURN_FEATURES, [float(v) for v in scaler_step.mean_])),
            "scaler_stds": dict(zip(CHURN_FEATURES, [float(v) for v in scaler_step.scale_])),
        },
        "coefficients": dict(zip(CHURN_FEATURES, [float(v) for v in lr_step.coef_[0]])),
        "intercept": float(lr_step.intercept_[0]),
    }

    CHURN_METADATA_PATH.write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    print("Exported churn model successfully:")
    print(json.dumps(metadata, indent=2))


if __name__ == "__main__":
    main()
