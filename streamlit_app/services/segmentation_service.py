"""Customer Segmentation inference and RFM analytics service using saved K-Means pipeline."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from sklearn.decomposition import PCA
from sklearn.metrics import silhouette_score
import skops.io as sio
import streamlit as st

from streamlit_app.services.database import run_query
from streamlit_app.utils.validation import validate_rfm_inputs

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SEGMENTATION_MODEL_PATH = (
    PROJECT_ROOT
    / "models/c:/Users/Ard Al Jood/OneDrive - Alexandria University/Desktop/Customer_Segmentation/notebooks/mlruns/1/models/m-083634a00aae48b6bf856d89b5332870/artifacts/model.skops"
)
RFM_FEATURES = ["Recency", "Frequency", "Monetary"]


@dataclass(frozen=True)
class ClusterAssignmentResult:
    """Result of assigning a customer RFM vector to a K-Means cluster."""

    cluster_id: int
    pca_1: float
    pca_2: float
    distance_to_centroid: float
    profile_summary: str
    input_df: pd.DataFrame


@st.cache_resource(show_spinner=False)
def load_segmentation_pipeline():
    """Load the persisted K-Means RFM pipeline without retraining."""
    if not SEGMENTATION_MODEL_PATH.exists():
        raise FileNotFoundError(
            f"Saved Customer Segmentation model not found at: {SEGMENTATION_MODEL_PATH}"
        )
    untrusted = sio.get_untrusted_types(file=SEGMENTATION_MODEL_PATH)
    return sio.load(SEGMENTATION_MODEL_PATH, trusted=untrusted)


def _describe_cluster_from_stats(row: pd.Series, all_stats: pd.DataFrame) -> str:
    """Create a strictly data-grounded description from observed cluster means."""
    rec = float(row["Avg_Recency"])
    freq = float(row["Avg_Frequency"])
    mon = float(row["Avg_Monetary"])

    rec_rank = "recent" if rec <= all_stats["Avg_Recency"].quantile(0.25) else (
        "mid-recency" if rec <= all_stats["Avg_Recency"].median() else "long-lapsed"
    )
    freq_desc = "repeat multi-order" if freq >= 1.5 else "single-order (avg 1.00)"
    spend_tier = (
        "highest average spend"
        if mon >= all_stats["Avg_Monetary"].max() - 1e-6
        else (
            "upper-mid spend"
            if mon >= all_stats["Avg_Monetary"].median()
            else (
                "moderate spend"
                if mon > all_stats["Avg_Monetary"].min() + 1e-6
                else "lowest average spend"
            )
        )
    )
    return (
        f"{rec_rank.capitalize()}, {freq_desc} customers with {spend_tier} "
        f"(avg recency {rec:.1f}d, avg frequency {freq:.2f}, avg monetary ${mon:,.2f})."
    )


@st.cache_data(ttl=600, show_spinner=False)
def compute_segmentation_overview() -> dict[str, Any]:
    """Load Gold Complete-order RFM cohort, apply saved K-Means pipeline, and compute 2D PCA."""
    rfm = run_query(
        """
        WITH max_dt AS (
            SELECT MAX(dd.full_date) + 1 AS snapshot_date
            FROM gold.fact_sales fs
            JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
            WHERE fs.order_date_key <> -1
        ),
        order_totals AS (
            SELECT
                du.user_id,
                fs.order_id,
                dd.full_date AS order_date,
                SUM(fs.sale_price) AS order_spend
            FROM gold.fact_sales fs
            JOIN gold.dim_user du ON du.user_key = fs.user_key
            JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
            WHERE fs.status = 'Complete'
              AND du.user_key <> -1
              AND fs.order_date_key <> -1
            GROUP BY du.user_id, fs.order_id, dd.full_date
        )
        SELECT
            ot.user_id,
            ((SELECT snapshot_date FROM max_dt) - MAX(ot.order_date))::int AS "Recency",
            COUNT(DISTINCT ot.order_id)::int AS "Frequency",
            SUM(ot.order_spend)::float AS "Monetary"
        FROM order_totals ot
        GROUP BY ot.user_id
        ORDER BY ot.user_id
        """
    )

    pipe = load_segmentation_pipeline()
    X = rfm[RFM_FEATURES]
    rfm["Cluster"] = pipe.predict(X)
    X_scaled = pipe[:-1].transform(X)

    sil = float(silhouette_score(X_scaled, rfm["Cluster"]))
    inertia = float(pipe.named_steps["kmeans"].inertia_)

    pca = PCA(n_components=2, random_state=42)
    coords = pca.fit_transform(X_scaled)
    rfm["PCA1"] = coords[:, 0]
    rfm["PCA2"] = coords[:, 1]

    centroids_pca = pca.transform(pipe.named_steps["kmeans"].cluster_centers_)

    summary = (
        rfm.groupby("Cluster")
        .agg(
            Customers=("user_id", "count"),
            Avg_Recency=("Recency", "mean"),
            Median_Recency=("Recency", "median"),
            Avg_Frequency=("Frequency", "mean"),
            Avg_Monetary=("Monetary", "mean"),
            Median_Monetary=("Monetary", "median"),
            Total_Monetary=("Monetary", "sum"),
        )
        .reset_index()
    )
    total_customers = int(len(rfm))
    total_monetary = float(rfm["Monetary"].sum())
    summary["Customer_Share_Pct"] = (summary["Customers"] / total_customers) * 100.0
    summary["Revenue_Share_Pct"] = (summary["Total_Monetary"] / total_monetary) * 100.0
    summary["Interpretation"] = summary.apply(
        lambda r: _describe_cluster_from_stats(r, summary), axis=1
    )

    return {
        "rfm": rfm,
        "summary": summary.round(2),
        "n_clusters": int(pipe.named_steps["kmeans"].n_clusters),
        "total_customers": total_customers,
        "silhouette_score": sil,
        "inertia": inertia,
        "pca_variance_ratio": pca.explained_variance_ratio_.tolist(),
        "pca_total_variance": float(pca.explained_variance_ratio_.sum()),
        "centroids_pca": centroids_pca,
        "pca_components": pca.components_,
        "pca_mean": pca.mean_,
    }


def assign_customer_cluster(
    recency: float,
    frequency: float,
    monetary: float,
) -> ClusterAssignmentResult:
    """Assign a new customer RFM profile to the existing K-Means cluster and PCA space."""
    validated = validate_rfm_inputs(recency=recency, frequency=frequency, monetary=monetary)
    input_df = pd.DataFrame([validated])[RFM_FEATURES]

    pipe = load_segmentation_pipeline()
    cluster_id = int(pipe.predict(input_df)[0])
    scaled_vec = pipe[:-1].transform(input_df)[0]
    centroid = pipe.named_steps["kmeans"].cluster_centers_[cluster_id]
    distance = float(np.linalg.norm(scaled_vec - centroid))

    overview = compute_segmentation_overview()
    pca_coords = (scaled_vec - overview["pca_mean"]) @ overview["pca_components"].T
    summary_df = overview["summary"]
    row = summary_df[summary_df["Cluster"] == cluster_id].iloc[0]

    return ClusterAssignmentResult(
        cluster_id=cluster_id,
        pca_1=float(pca_coords[0]),
        pca_2=float(pca_coords[1]),
        distance_to_centroid=distance,
        profile_summary=str(row["Interpretation"]),
        input_df=input_df,
    )
