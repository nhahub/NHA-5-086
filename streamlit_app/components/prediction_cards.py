"""Premium prediction result card components for Machine Learning Lab."""

from __future__ import annotations

import html

import streamlit as st

from streamlit_app.components.layout import status_pill_html
from streamlit_app.utils.formatting import format_currency, format_percent


def render_churn_verdict_card(
    predicted_label: str,
    churn_prob: float,
    active_prob: float,
    threshold: float,
    model_name: str,
) -> None:
    """Render a distinct, high-clarity CHURNED vs ACTIVE prediction result panel."""
    is_churned = predicted_label == "CHURNED"
    panel_cls = "pred-panel-churned" if is_churned else "pred-panel-active"
    pill = status_pill_html(
        "HIGH CHURN RISK · CHURNED (1)" if is_churned else "RETAINED · ACTIVE (0)",
        variant="danger" if is_churned else "success",
    )
    verdict_color = "#F87171" if is_churned else "#34D399"
    interpretation = (
        f"Predicted churn probability ({churn_prob:.2%}) meets or exceeds the decision threshold "
        f"({threshold:.3f}). Recommend targeted retention outreach."
        if is_churned
        else f"Predicted churn probability ({churn_prob:.2%}) is below the decision threshold "
        f"({threshold:.3f}), classifying this customer as active."
    )
    bar_pct = min(max(churn_prob * 100.0, 0.0), 100.0)
    thresh_pct = min(max(threshold * 100.0, 0.0), 100.0)

    st.markdown(
        f"""
        <div class="pred-panel {panel_cls}">
            <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:0.5rem;">
                <span style="font-family:var(--font-mono); font-size:0.74rem; color:#94A3B8; text-transform:uppercase; letter-spacing:0.1em;">
                    {html.escape(model_name)}
                </span>
                {pill}
            </div>
            <div class="pred-verdict" style="color:{verdict_color};">
                {html.escape(predicted_label)}
            </div>
            <div style="font-size:0.88rem; color:#CBD5E1; margin-bottom:1.1rem; line-height:1.5;">
                {html.escape(interpretation)}
            </div>
            <div style="display:grid; grid-template-columns:repeat(3, minmax(0, 1fr)); gap:0.85rem; margin-bottom:1.1rem;">
                <div style="background:rgba(8,10,15,0.55); border:1px solid rgba(255,255,255,0.07); border-radius:10px; padding:0.75rem 0.9rem;">
                    <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">Churn Probability</div>
                    <div style="font-size:1.3rem; font-weight:700; color:#F87171; font-variant-numeric:tabular-nums;">{format_percent(churn_prob, 2, is_ratio=True)}</div>
                </div>
                <div style="background:rgba(8,10,15,0.55); border:1px solid rgba(255,255,255,0.07); border-radius:10px; padding:0.75rem 0.9rem;">
                    <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">Active Probability</div>
                    <div style="font-size:1.3rem; font-weight:700; color:#34D399; font-variant-numeric:tabular-nums;">{format_percent(active_prob, 2, is_ratio=True)}</div>
                </div>
                <div style="background:rgba(8,10,15,0.55); border:1px solid rgba(255,255,255,0.07); border-radius:10px; padding:0.75rem 0.9rem;">
                    <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">Decision Threshold</div>
                    <div style="font-size:1.3rem; font-weight:700; color:#22D3EE; font-variant-numeric:tabular-nums;">{threshold:.3f}</div>
                </div>
            </div>
            <div style="font-size:0.74rem; color:#94A3B8; margin-bottom:0.35rem;">
                Churn Risk Meter (marker at threshold {threshold:.3f})
            </div>
            <div style="position:relative; height:10px; background:rgba(255,255,255,0.08); border-radius:999px; overflow:visible;">
                <div style="width:{bar_pct:.2f}%; height:100%; border-radius:999px; background:linear-gradient(90deg, #10B981, #F59E0B 50%, #EF4444);"></div>
                <div style="position:absolute; left:{thresh_pct:.2f}%; top:-4px; width:2px; height:18px; background:#22D3EE;"></div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_forecast_comparison_cards(
    lr_rev: float,
    rf_rev: float,
    lr_prof: float,
    rf_prof: float,
) -> None:
    """Render side-by-side Linear Regression vs Random Forest forecast cards."""
    rev_diff = lr_rev - rf_rev
    prof_diff = lr_prof - rf_prof
    lr_margin = (lr_prof / lr_rev * 100.0) if lr_rev else 0.0
    rf_margin = (rf_prof / rf_rev * 100.0) if rf_rev else 0.0

    col1, col2 = st.columns(2, gap="medium")
    with col1:
        st.markdown(
            f"""
            <div class="pred-panel pred-panel-neutral">
                <div style="font-family:var(--font-mono); font-size:0.72rem; color:#22D3EE; text-transform:uppercase; letter-spacing:0.1em;">
                    TARGET 01 · MONTHLY REVENUE
                </div>
                <div style="display:grid; grid-template-columns:1fr 1fr; gap:0.85rem; margin-top:0.9rem;">
                    <div style="background:rgba(8,10,15,0.55); border:1px solid rgba(34,211,238,0.28); border-radius:10px; padding:0.85rem;">
                        <div style="font-size:0.74rem; color:#94A3B8;">Linear Regression</div>
                        <div style="font-size:1.45rem; font-weight:700; color:#F1F5F9; font-variant-numeric:tabular-nums;">{format_currency(lr_rev)}</div>
                        <div style="font-size:0.73rem; color:#22D3EE; margin-top:0.2rem;">Test R² = 0.8349</div>
                    </div>
                    <div style="background:rgba(8,10,15,0.55); border:1px solid rgba(139,92,246,0.28); border-radius:10px; padding:0.85rem;">
                        <div style="font-size:0.74rem; color:#94A3B8;">Random Forest</div>
                        <div style="font-size:1.45rem; font-weight:700; color:#F1F5F9; font-variant-numeric:tabular-nums;">{format_currency(rf_rev)}</div>
                        <div style="font-size:0.73rem; color:#C4B5FD; margin-top:0.2rem;">Test R² = -1.7608</div>
                    </div>
                </div>
                <div style="margin-top:0.8rem; font-size:0.8rem; color:#94A3B8;">
                    Model spread (LR − RF): <strong style="color:#F1F5F9;">{format_currency(rev_diff)}</strong>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with col2:
        st.markdown(
            f"""
            <div class="pred-panel pred-panel-neutral">
                <div style="font-family:var(--font-mono); font-size:0.72rem; color:#C4B5FD; text-transform:uppercase; letter-spacing:0.1em;">
                    TARGET 02 · MONTHLY PROFIT
                </div>
                <div style="display:grid; grid-template-columns:1fr 1fr; gap:0.85rem; margin-top:0.9rem;">
                    <div style="background:rgba(8,10,15,0.55); border:1px solid rgba(34,211,238,0.28); border-radius:10px; padding:0.85rem;">
                        <div style="font-size:0.74rem; color:#94A3B8;">Linear Regression</div>
                        <div style="font-size:1.45rem; font-weight:700; color:#F1F5F9; font-variant-numeric:tabular-nums;">{format_currency(lr_prof)}</div>
                        <div style="font-size:0.73rem; color:#10B981; margin-top:0.2rem;">Implied Margin: {lr_margin:.1f}%</div>
                    </div>
                    <div style="background:rgba(8,10,15,0.55); border:1px solid rgba(139,92,246,0.28); border-radius:10px; padding:0.85rem;">
                        <div style="font-size:0.74rem; color:#94A3B8;">Random Forest</div>
                        <div style="font-size:1.45rem; font-weight:700; color:#F1F5F9; font-variant-numeric:tabular-nums;">{format_currency(rf_prof)}</div>
                        <div style="font-size:0.73rem; color:#C4B5FD; margin-top:0.2rem;">Implied Margin: {rf_margin:.1f}%</div>
                    </div>
                </div>
                <div style="margin-top:0.8rem; font-size:0.8rem; color:#94A3B8;">
                    Model spread (LR − RF): <strong style="color:#F1F5F9;">{format_currency(prof_diff)}</strong>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )


def render_cluster_assignment_card(
    cluster_id: int,
    pca_1: float,
    pca_2: float,
    distance: float,
    profile_summary: str,
) -> None:
    """Render assigned K-Means cluster card."""
    pill = status_pill_html(f"ASSIGNED CLUSTER {cluster_id}", variant="violet")
    st.markdown(
        f"""
        <div class="pred-panel pred-panel-neutral">
            <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:0.5rem;">
                <span style="font-family:var(--font-mono); font-size:0.74rem; color:#94A3B8; text-transform:uppercase; letter-spacing:0.1em;">
                    K-MEANS RFM PIPELINE (K = 4)
                </span>
                {pill}
            </div>
            <div class="pred-verdict" style="color:#F1F5F9;">
                Cluster {cluster_id}
            </div>
            <div style="font-size:0.88rem; color:#CBD5E1; margin-bottom:1rem; line-height:1.5;">
                {html.escape(profile_summary)}
            </div>
            <div style="display:grid; grid-template-columns:repeat(3, minmax(0, 1fr)); gap:0.8rem;">
                <div style="background:rgba(8,10,15,0.55); border:1px solid rgba(255,255,255,0.07); border-radius:10px; padding:0.7rem 0.85rem;">
                    <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">PCA 1</div>
                    <div style="font-size:1.15rem; font-weight:700; color:#22D3EE; font-variant-numeric:tabular-nums;">{pca_1:.3f}</div>
                </div>
                <div style="background:rgba(8,10,15,0.55); border:1px solid rgba(255,255,255,0.07); border-radius:10px; padding:0.7rem 0.85rem;">
                    <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">PCA 2</div>
                    <div style="font-size:1.15rem; font-weight:700; color:#C4B5FD; font-variant-numeric:tabular-nums;">{pca_2:.3f}</div>
                </div>
                <div style="background:rgba(8,10,15,0.55); border:1px solid rgba(255,255,255,0.07); border-radius:10px; padding:0.7rem 0.85rem;">
                    <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">Scaled Dist.</div>
                    <div style="font-size:1.15rem; font-weight:700; color:#F1F5F9; font-variant-numeric:tabular-nums;">{distance:.3f}</div>
                </div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
