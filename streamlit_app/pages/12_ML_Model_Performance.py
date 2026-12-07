"""12 · ML Model Performance — saved evaluations and prediction activity."""

from pathlib import Path
import sqlite3
import sys

import pandas as pd
import plotly.express as px
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from streamlit_app.components.header import render_page_header  # noqa: E402
from streamlit_app.components.layout import render_empty_state, render_section_header  # noqa: E402
from streamlit_app.services.monitoring_service import get_model_tracker_data  # noqa: E402

render_page_header(
    eyebrow="DATAFORGE · MODEL PERFORMANCE",
    title="ML Model Performance Tracker",
    subtitle="Compare saved evaluation results and inspect the latest recorded prediction batch activity.",
    badge_label="Saved Metrics · No Retraining",
    badge_variant="violet",
)

try:
    tracker = get_model_tracker_data()
except (OSError, ValueError, KeyError, sqlite3.Error) as exc:
    st.error(f"Could not read saved model metrics: {exc}")
    st.stop()

metric_rows: list[dict] = []
churn = tracker["churn"]
if churn:
    test = churn.get("test_metrics", {})
    for name, key in (("Accuracy", "accuracy"), ("Precision", "precision"), ("Recall", "recall"), ("F1", "f1_score"), ("ROC-AUC", "roc_auc"), ("PR-AUC", "pr_auc")):
        if key in test:
            metric_rows.append({"task": "Churn classification", "model": churn.get("model_name", "Saved churn model"), "metric": name, "value": float(test[key]), "evaluation": "Held-out test set"})

for task, names in (("Revenue forecast", (("lr_revenue", "Linear Regression"), ("rf_revenue", "Random Forest"))),):
    for key, label in names:
        for metric, value in tracker["revenue"].get(key, {}).items():
            metric_rows.append({"task": task, "model": label, "metric": metric.upper(), "value": float(value), "evaluation": "Saved MLflow evaluation"})

profit = tracker["profit"] or {}
for key, label in (("lr_profit", "Linear Regression"), ("rf_profit", "Random Forest")):
    for metric, value in profit.get(key, {}).items():
        metric_rows.append({"task": "Profit forecast", "model": label, "metric": metric.upper(), "value": float(value), "evaluation": "Saved held-out evaluation"})

metrics_df = pd.DataFrame(metric_rows, columns=["task", "model", "metric", "value", "evaluation"])
if metrics_df.empty:
    render_empty_state("No saved evaluation metrics", "The project did not provide readable saved test/evaluation metrics.")
else:
    render_section_header("Model comparison", "Classification and regression use their existing task-appropriate metrics.")
    preferred = metrics_df[(metrics_df["metric"].isin(["F1", "R2"]))].copy()
    best_lines = []
    for task, metric_name in (("Churn classification", "F1"), ("Revenue forecast", "R2"), ("Profit forecast", "R2")):
        candidates = preferred[(preferred["task"] == task) & (preferred["metric"] == metric_name)]
        if not candidates.empty:
            best = candidates.loc[candidates["value"].idxmax()]
            best_lines.append(f"**{task} best by {metric_name}:** {best['model']} ({best['value']:.4f})")
    for line in best_lines:
        st.markdown(line)

    selected_task = st.selectbox("Task", sorted(metrics_df["task"].unique()))
    selected_metrics = metrics_df[metrics_df["task"] == selected_task]
    if selected_task == "Churn classification":
        chart_df = selected_metrics[selected_metrics["metric"].isin(["Accuracy", "Precision", "Recall", "F1", "ROC-AUC", "PR-AUC"])]
        fig = px.bar(chart_df, x="metric", y="value", color="metric", range_y=[0, 1], text_auto=".3f")
    else:
        chart_df = selected_metrics[selected_metrics["metric"].isin(["R2", "MAE", "RMSE", "MSE", "MAPE"])].copy()
        if chart_df.empty:
            render_empty_state("No compatible metrics", "Saved evaluation artifacts do not contain comparable metrics for this task.")
            fig = None
        else:
            fig = px.bar(chart_df, x="metric", y="value", color="model", barmode="group", facet_col="metric", facet_col_wrap=3)
    if fig is not None:
        fig.update_layout(height=340, margin=dict(l=8, r=8, t=25, b=8), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", showlegend=selected_task != "Churn classification")
        st.plotly_chart(fig, width="stretch")
    st.dataframe(selected_metrics, width="stretch", hide_index=True)

render_section_header("Prediction activity", "Counts come from the latest saved run summary; this is inference volume, not evaluation performance.")
summary = tracker["summary"] or {}
activity = []
for key, label, count_key in (("churn", "Churn customers scored", "customers_scored"), ("forecasting", "Forecast backtest months", "backtest_months"), ("segmentation", "Customers segmented", "customers_segmented")):
    if key in summary and count_key in summary[key]:
        activity.append({"activity": label, "count": int(summary[key][count_key]), "generated_utc": summary.get("generated_at_utc", "Unknown")})
if activity:
    st.dataframe(activity, width="stretch", hide_index=True)
else:
    render_empty_state("No saved prediction summary", "Run metadata is unavailable; prediction counts are not estimated from model metrics.")
if not tracker["outputs"].empty:
    st.caption("Output artifact timestamps are file modification times and are shown as activity metadata only.")
    st.dataframe(tracker["outputs"], width="stretch", hide_index=True)

st.info("The saved segmentation artifact is a K-Means clustering model. Accuracy, precision, recall, and F1 are not applicable without ground-truth cluster labels; no clustering quality score is inferred here.")
