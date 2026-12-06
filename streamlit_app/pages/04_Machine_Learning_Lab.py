"""04 · Machine Learning Lab — Churn Intelligence, Forecasting & Customer Segmentation."""

from __future__ import annotations

import math
from pathlib import Path
import sys

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from streamlit_app.components.charts import (  # noqa: E402
    PALETTE,
    render_chart_header,
    style_plotly_figure,
)
from streamlit_app.components.header import render_page_header  # noqa: E402
from streamlit_app.components.layout import (  # noqa: E402
    render_section_header,
)
from streamlit_app.components.metrics import render_kpi_row  # noqa: E402
from streamlit_app.components.prediction_cards import (  # noqa: E402
    render_churn_verdict_card,
    render_cluster_assignment_card,
    render_forecast_comparison_cards,
)
from streamlit_app.components.tables import render_data_table  # noqa: E402
from streamlit_app.services.churn_service import (  # noqa: E402
    CHURN_THRESHOLD,
    get_churn_model_metadata,
    load_sample_customers_for_churn,
    predict_churn,
)
from streamlit_app.services.database import DatabaseQueryError  # noqa: E402
from streamlit_app.services.forecasting_service import (  # noqa: E402
    get_forecast_backtest_and_history,
    predict_forecast,
)
from streamlit_app.services.segmentation_service import (  # noqa: E402
    assign_customer_cluster,
    compute_segmentation_overview,
)
from streamlit_app.utils.formatting import (  # noqa: E402
    format_currency,
    format_number,
    format_percent,
)

render_page_header(
    eyebrow="04 · MACHINE LEARNING LAB",
    title="Production ML Inference Studio",
    subtitle=(
        "Three real inference engines powered by the project's pre-trained scikit-learn "
        "pipelines and Gold warehouse features — zero runtime retraining."
    ),
    badge_label="Pre-Trained Artifacts · Zero Retraining",
    badge_variant="violet",
)

tab_churn, tab_forecast, tab_seg = st.tabs(
    [
        "Customer Churn Intelligence",
        "Revenue & Profit Forecasting",
        "Customer Segmentation Studio",
    ]
)

# =============================================================================
# TAB A: CUSTOMER CHURN INTELLIGENCE
# =============================================================================
with tab_churn:
    churn_meta = get_churn_model_metadata()
    mlflow_m = churn_meta.get("mlflow_metrics", {})
    nb_eval = churn_meta["notebook_eval"]

    render_kpi_row(
        [
            {
                "label": "Active Pipeline",
                "value": "Logistic Regression",
                "delta": "Median Imputer (+indicator) + StandardScaler",
                "accent": "cyan",
            },
            {
                "label": "Decision Threshold",
                "value": f"{CHURN_THRESHOLD:.3f}",
                "delta": "Preserved production cutoff",
                "accent": "violet",
            },
            {
                "label": "Test ROC-AUC · PR-AUC",
                "value": f"{nb_eval['roc_auc']:.4f} · {nb_eval['pr_auc']:.4f}",
                "delta": f"MLflow run {churn_meta['mlflow_run_id'][:8]}",
                "accent": "emerald",
            },
            {
                "label": "Balanced Accuracy",
                "value": f"{nb_eval['balanced_accuracy']:.4f}",
                "delta": f"{nb_eval['train_customers']:,} cohort customers",
                "accent": "amber",
            },
        ]
    )

    st.markdown("<div style='height:0.65rem;'></div>", unsafe_allow_html=True)

    # Optional real-customer preset loader from Gold
    preset_defaults = {
        "Recency": 120,
        "Total_Orders": 2,
        "Total_Items": 3,
        "Total_Spent": 185.50,
        "Category_Diversity": 2,
        "Avg_Purchase_Gap": 45.0,
        "missing_gap": False,
        "Account_Age": 360,
    }
    try:
        sample_customers = load_sample_customers_for_churn(limit=25)
    except DatabaseQueryError:
        sample_customers = pd.DataFrame()

    if not sample_customers.empty:
        col_pre1, col_pre2 = st.columns([2.2, 1.0], gap="small")
        with col_pre1:
            sample_options = ["Custom Manual Entry"] + [
                f"User {r.user_id} · {r.full_name} (Orders: {r.Total_Orders}, Spent: ${r.Total_Spent:,.2f}, Recency: {r.Recency}d)"
                for r in sample_customers.itertuples()
            ]
            selected_sample = st.selectbox(
                "Load real customer vector from Gold warehouse (snapshot 2021-06-01)",
                options=sample_options,
                key="churn_sample_select",
            )
        if selected_sample != "Custom Manual Entry":
            idx = sample_options.index(selected_sample) - 1
            row = sample_customers.iloc[idx]
            gap_val = row["Avg_Purchase_Gap"]
            gap_is_na = gap_val is None or (isinstance(gap_val, float) and math.isnan(gap_val))
            preset_defaults = {
                "Recency": int(max(0, row["Recency"])),
                "Total_Orders": int(max(1, row["Total_Orders"])),
                "Total_Items": int(max(1, row["Total_Items"])),
                "Total_Spent": float(max(0.0, row["Total_Spent"])),
                "Category_Diversity": int(max(1, row["Category_Diversity"])),
                "Avg_Purchase_Gap": 0.0 if gap_is_na else float(max(0.0, gap_val)),
                "missing_gap": bool(gap_is_na),
                "Account_Age": int(max(0, row["Account_Age"])),
            }

    col_form, col_result = st.columns([1.15, 1.0], gap="large")

    with col_form:
        render_section_header("Customer Feature Input", "8 required features")
        with st.form("churn_prediction_form"):
            c1, c2 = st.columns(2, gap="small")
            recency = c1.number_input(
                "Recency (days since last order)",
                min_value=0,
                value=preset_defaults["Recency"],
                step=1,
            )
            account_age = c2.number_input(
                "Account_Age (days since signup)",
                min_value=0,
                value=preset_defaults["Account_Age"],
                step=1,
            )

            c3, c4 = st.columns(2, gap="small")
            total_orders = c3.number_input(
                "Total_Orders",
                min_value=1,
                value=preset_defaults["Total_Orders"],
                step=1,
            )
            total_items = c4.number_input(
                "Total_Items",
                min_value=1,
                value=preset_defaults["Total_Items"],
                step=1,
            )

            c5, c6 = st.columns(2, gap="small")
            total_spent = c5.number_input(
                "Total_Spent ($)",
                min_value=0.0,
                value=float(preset_defaults["Total_Spent"]),
                step=10.0,
                format="%.2f",
            )
            category_diversity = c6.number_input(
                "Category_Diversity (distinct categories)",
                min_value=1,
                value=preset_defaults["Category_Diversity"],
                step=1,
            )

            auto_aov_val = float(total_spent) / float(total_orders)
            override_aov = st.checkbox(
                f"Override auto-calculated Avg_Order_Value (auto = ${auto_aov_val:,.2f})",
                value=False,
            )
            manual_aov = st.number_input(
                "Avg_Order_Value ($)",
                min_value=0.0,
                value=round(auto_aov_val, 2),
                step=5.0,
                format="%.2f",
                disabled=not override_aov,
            )

            c7, c8 = st.columns([1.0, 1.0], gap="small")
            missing_gap = c7.checkbox(
                "Avg_Purchase_Gap is missing (NaN — single-order customer)",
                value=preset_defaults["missing_gap"],
            )
            avg_purchase_gap = c8.number_input(
                "Avg_Purchase_Gap (days)",
                min_value=0.0,
                value=float(preset_defaults["Avg_Purchase_Gap"]),
                step=1.0,
                format="%.2f",
                disabled=missing_gap,
            )

            submitted_churn = st.form_submit_button(
                "Run Churn Prediction", type="primary", width="stretch"
            )

    with col_result:
        render_section_header("Inference Result", f"Threshold = {CHURN_THRESHOLD:.3f}")
        try:
            aov_arg = float(manual_aov) if override_aov else None
            gap_arg = None if missing_gap else float(avg_purchase_gap)
            churn_res = predict_churn(
                recency=int(recency),
                total_orders=int(total_orders),
                total_items=int(total_items),
                total_spent=float(total_spent),
                avg_order_value=aov_arg,
                category_diversity=int(category_diversity),
                avg_purchase_gap=gap_arg,
                account_age=int(account_age),
            )
            if submitted_churn:
                st.toast("Churn inference completed.", icon="✅")

            render_churn_verdict_card(
                predicted_label=churn_res.predicted_label,
                churn_prob=churn_res.churn_probability,
                active_prob=churn_res.active_probability,
                threshold=churn_res.threshold,
                model_name=churn_meta["model_name"],
            )

            st.markdown("<div style='height:0.65rem;'></div>", unsafe_allow_html=True)
            render_chart_header(
                "Model Input Feature Vector",
                "Exact 8-feature order & types passed to SimpleImputer → StandardScaler → LogisticRegression",
            )
            render_data_table(churn_res.input_df, height="auto")
        except Exception as exc:
            st.error(f"Churn prediction failed: {exc}")

    with st.expander("Pipeline Architecture & Saved Artifact Provenance", expanded=False):
        st.markdown(
            f"""
            - **Artifact Path:** `{churn_meta['artifact_path']}`
            - **MLflow Run ID:** `{churn_meta['mlflow_run_id']}` (`TheLook_Churn_Prediction`)
            - **Pipeline Steps:** `{' -> '.join(churn_meta['pipeline_steps'])}`
            - **Decision Threshold Note:** {churn_meta['notebook_threshold_note']}
            - **Logged MLflow Test Metrics (threshold-independent & default 0.5):**
              Accuracy `{mlflow_m.get('accuracy', 0):.4f}`, Precision `{mlflow_m.get('precision', 0):.4f}`,
              Recall `{mlflow_m.get('recall', 0):.4f}`, F1 `{mlflow_m.get('f1_score', 0):.4f}`,
              ROC-AUC `{mlflow_m.get('roc_auc', 0):.4f}`
            """
        )

# =============================================================================
# TAB B: REVENUE & PROFIT FORECASTING
# =============================================================================
with tab_forecast:
    try:
        backtest_df, forecast_meta = get_forecast_backtest_and_history()
    except Exception as exc:
        st.error(f"Could not load forecasting history/models: {exc}")
        st.stop()

    rev_m = forecast_meta.get("revenue_metrics", {})
    prof_m = forecast_meta.get("profit_metrics", {})

    render_kpi_row(
        [
            {
                "label": "LR Revenue Test R² · MAE",
                "value": f"{rev_m.get('lr_revenue', {}).get('R2', 0.8349):.4f}",
                "delta": f"MAE {format_currency(rev_m.get('lr_revenue', {}).get('MAE', 27066.86))}",
                "accent": "cyan",
            },
            {
                "label": "RF Revenue Test R² · MAE",
                "value": f"{rev_m.get('rf_revenue', {}).get('R2', -1.7608):.4f}",
                "delta": f"MAE {format_currency(rev_m.get('rf_revenue', {}).get('MAE', 142868.85))}",
                "accent": "violet",
            },
            {
                "label": "LR Profit Test R² · MAE",
                "value": f"{prof_m.get('lr_profit', {}).get('R2', 0.8440):.4f}",
                "delta": f"MAE {format_currency(prof_m.get('lr_profit', {}).get('MAE', 13858.01))}",
                "accent": "emerald",
            },
            {
                "label": "RF Profit Test R² · MAE",
                "value": f"{prof_m.get('rf_profit', {}).get('R2', -1.7515):.4f}",
                "delta": f"MAE {format_currency(prof_m.get('rf_profit', {}).get('MAE', 73689.03))}",
                "accent": "amber",
            },
        ]
    )

    st.markdown("<div style='height:0.65rem;'></div>", unsafe_allow_html=True)

    # Preset selector from real historical months in backtest_df
    preset_rows = backtest_df.tail(6).reset_index(drop=True)
    preset_labels = [
        f"Real Gold Month: {r.Month.strftime('%Y-%m')} (Actual Rev ${r.Monthly_Revenue:,.0f} / Profit ${r.Monthly_Profit:,.0f})"
        for r in preset_rows.itertuples()
    ]
    sel_preset = st.selectbox(
        "Initialize 3-month lags from actual Gold history (or edit values below)",
        options=preset_labels,
        index=len(preset_labels) - 1,
        key="forecast_preset_select",
    )
    p_row = preset_rows.iloc[preset_labels.index(sel_preset)]

    with st.form("forecast_form"):
        render_section_header(
            "Historical 3-Month Lag Inputs",
            "Organised into the exact 4 lag groups + target calendar period",
        )
        g1, g2, g3, g4 = st.columns(4, gap="medium")
        with g1:
            st.markdown("**1. Monthly Revenue ($)**")
            rev_l1 = st.number_input("Revenue Lag 1 (t−1)", min_value=0.0, value=float(round(p_row["Monthly_Revenue_Lag_1"], 2)), step=1000.0, format="%.2f")
            rev_l2 = st.number_input("Revenue Lag 2 (t−2)", min_value=0.0, value=float(round(p_row["Monthly_Revenue_Lag_2"], 2)), step=1000.0, format="%.2f")
            rev_l3 = st.number_input("Revenue Lag 3 (t−3)", min_value=0.0, value=float(round(p_row["Monthly_Revenue_Lag_3"], 2)), step=1000.0, format="%.2f")
        with g2:
            st.markdown("**2. Monthly Profit ($)**")
            prof_l1 = st.number_input("Profit Lag 1 (t−1)", value=float(round(p_row["Monthly_Profit_Lag_1"], 2)), step=500.0, format="%.2f")
            prof_l2 = st.number_input("Profit Lag 2 (t−2)", value=float(round(p_row["Monthly_Profit_Lag_2"], 2)), step=500.0, format="%.2f")
            prof_l3 = st.number_input("Profit Lag 3 (t−3)", value=float(round(p_row["Monthly_Profit_Lag_3"], 2)), step=500.0, format="%.2f")
        with g3:
            st.markdown("**3. Monthly Orders**")
            ord_l1 = st.number_input("Orders Lag 1 (t−1)", min_value=0.0, value=float(p_row["Monthly_Orders_Lag_1"]), step=25.0, format="%.0f")
            ord_l2 = st.number_input("Orders Lag 2 (t−2)", min_value=0.0, value=float(p_row["Monthly_Orders_Lag_2"]), step=25.0, format="%.0f")
            ord_l3 = st.number_input("Orders Lag 3 (t−3)", min_value=0.0, value=float(p_row["Monthly_Orders_Lag_3"]), step=25.0, format="%.0f")
        with g4:
            st.markdown("**4. Monthly Units Sold**")
            unit_l1 = st.number_input("Units Lag 1 (t−1)", min_value=0.0, value=float(p_row["Monthly_Units_Sold_Lag_1"]), step=25.0, format="%.0f")
            unit_l2 = st.number_input("Units Lag 2 (t−2)", min_value=0.0, value=float(p_row["Monthly_Units_Sold_Lag_2"]), step=25.0, format="%.0f")
            unit_l3 = st.number_input("Units Lag 3 (t−3)", min_value=0.0, value=float(p_row["Monthly_Units_Sold_Lag_3"]), step=25.0, format="%.0f")

        t1, t2, t3 = st.columns([1.0, 1.0, 1.4], gap="medium")
        with t1:
            month_number = st.number_input(
                "Target Month_Number (1–12)",
                min_value=1,
                max_value=12,
                value=int(p_row["Month_Number"]),
                step=1,
            )
        auto_quarter = (int(month_number) - 1) // 3 + 1
        with t2:
            override_q = st.checkbox(
                f"Override Quarter (auto = Q{auto_quarter})", value=False
            )
            quarter_val = st.number_input(
                "Quarter (1–4)",
                min_value=1,
                max_value=4,
                value=auto_quarter,
                step=1,
                disabled=not override_q,
            )
        with t3:
            auto_rm_rev = (rev_l1 + rev_l2 + rev_l3) / 3.0
            auto_rm_prof = (prof_l1 + prof_l2 + prof_l3) / 3.0
            auto_rm_ord = (ord_l1 + ord_l2 + ord_l3) / 3.0
            auto_rm_unit = (unit_l1 + unit_l2 + unit_l3) / 3.0
            override_rm = st.checkbox(
                "Override auto-calculated 3-month rolling means",
                value=False,
            )

        rm_override_dict = None
        if override_rm:
            rm1, rm2, rm3, rm4 = st.columns(4, gap="small")
            rm_rev = rm1.number_input("Revenue Rolling Mean 3", min_value=0.0, value=round(auto_rm_rev, 2), format="%.2f")
            rm_prof = rm2.number_input("Profit Rolling Mean 3", value=round(auto_rm_prof, 2), format="%.2f")
            rm_ord = rm3.number_input("Orders Rolling Mean 3", min_value=0.0, value=round(auto_rm_ord, 2), format="%.2f")
            rm_unit = rm4.number_input("Units Rolling Mean 3", min_value=0.0, value=round(auto_rm_unit, 2), format="%.2f")
            rm_override_dict = {
                "Monthly_Revenue_Rolling_Mean_3": rm_rev,
                "Monthly_Profit_Rolling_Mean_3": rm_prof,
                "Monthly_Orders_Rolling_Mean_3": rm_ord,
                "Monthly_Units_Sold_Rolling_Mean_3": rm_unit,
            }

        submitted_fc = st.form_submit_button(
            "Generate 4-Model Forecast", type="primary", width="stretch"
        )

    try:
        fc_res = predict_forecast(
            revenue_lags=(rev_l1, rev_l2, rev_l3),
            profit_lags=(prof_l1, prof_l2, prof_l3),
            orders_lags=(ord_l1, ord_l2, ord_l3),
            units_lags=(unit_l1, unit_l2, unit_l3),
            month_number=int(month_number),
            quarter=int(quarter_val) if override_q else None,
            rolling_means_override=rm_override_dict,
        )
        if submitted_fc:
            st.toast("Revenue & Profit forecast updated.", icon="✅")

        render_section_header("Forecast Predictions", "All 4 pre-trained models evaluated simultaneously")
        render_forecast_comparison_cards(
            lr_rev=fc_res.lr_revenue,
            rf_rev=fc_res.rf_revenue,
            lr_prof=fc_res.lr_profit,
            rf_prof=fc_res.rf_profit,
        )

        st.markdown("<div style='height:0.65rem;'></div>", unsafe_allow_html=True)

        fc_c1, fc_c2 = st.columns(2, gap="medium")
        with fc_c1:
            render_chart_header(
                "Revenue Forecast: Linear Regression vs. Random Forest",
                "Compared with recent 3-month lag context",
            )
            fig_fc_rev = go.Figure(
                data=[
                    go.Bar(
                        x=["Lag 3", "Lag 2", "Lag 1", "LR Forecast", "RF Forecast"],
                        y=[rev_l3, rev_l2, rev_l1, fc_res.lr_revenue, fc_res.rf_revenue],
                        marker_color=[
                            "rgba(148,163,184,0.45)",
                            "rgba(148,163,184,0.55)",
                            "rgba(148,163,184,0.7)",
                            PALETTE[0],
                            PALETTE[1],
                        ],
                        text=[
                            format_currency(v, 0)
                            for v in (rev_l3, rev_l2, rev_l1, fc_res.lr_revenue, fc_res.rf_revenue)
                        ],
                        textposition="outside",
                    )
                ]
            )
            style_plotly_figure(fig_fc_rev, height=340, y_title="USD ($)", show_legend=False)
            st.plotly_chart(fig_fc_rev, width="stretch")

        with fc_c2:
            render_chart_header(
                "Profit Forecast: Linear Regression vs. Random Forest",
                "Compared with recent 3-month lag context",
            )
            fig_fc_prof = go.Figure(
                data=[
                    go.Bar(
                        x=["Lag 3", "Lag 2", "Lag 1", "LR Forecast", "RF Forecast"],
                        y=[prof_l3, prof_l2, prof_l1, fc_res.lr_profit, fc_res.rf_profit],
                        marker_color=[
                            "rgba(148,163,184,0.45)",
                            "rgba(148,163,184,0.55)",
                            "rgba(148,163,184,0.7)",
                            PALETTE[2],
                            PALETTE[1],
                        ],
                        text=[
                            format_currency(v, 0)
                            for v in (prof_l3, prof_l2, prof_l1, fc_res.lr_profit, fc_res.rf_profit)
                        ],
                        textposition="outside",
                    )
                ]
            )
            style_plotly_figure(fig_fc_prof, height=340, y_title="USD ($)", show_legend=False)
            st.plotly_chart(fig_fc_prof, width="stretch")

        with st.expander("Historical 8-Month Test Set Backtest & 18-Feature Vector", expanded=False):
            bt1, bt2 = st.columns(2, gap="medium")
            with bt1:
                fig_bt_r = go.Figure()
                fig_bt_r.add_trace(go.Scatter(x=backtest_df["Month"], y=backtest_df["Monthly_Revenue"], name="Actual Revenue", mode="lines+markers", line=dict(color="#F1F5F9", width=2.5)))
                fig_bt_r.add_trace(go.Scatter(x=backtest_df["Month"], y=backtest_df["LR_Revenue_Pred"], name="Linear Regression", mode="lines+markers", line=dict(color=PALETTE[0], width=2)))
                fig_bt_r.add_trace(go.Scatter(x=backtest_df["Month"], y=backtest_df["RF_Revenue_Pred"], name="Random Forest", mode="lines+markers", line=dict(color=PALETTE[1], width=2, dash="dot")))
                style_plotly_figure(fig_bt_r, height=320, y_title="Revenue ($)")
                st.plotly_chart(fig_bt_r, width="stretch")
            with bt2:
                fig_bt_p = go.Figure()
                fig_bt_p.add_trace(go.Scatter(x=backtest_df["Month"], y=backtest_df["Monthly_Profit"], name="Actual Profit", mode="lines+markers", line=dict(color="#F1F5F9", width=2.5)))
                fig_bt_p.add_trace(go.Scatter(x=backtest_df["Month"], y=backtest_df["LR_Profit_Pred"], name="Linear Regression", mode="lines+markers", line=dict(color=PALETTE[2], width=2)))
                fig_bt_p.add_trace(go.Scatter(x=backtest_df["Month"], y=backtest_df["RF_Profit_Pred"], name="Random Forest", mode="lines+markers", line=dict(color=PALETTE[1], width=2, dash="dot")))
                style_plotly_figure(fig_bt_p, height=320, y_title="Profit ($)")
                st.plotly_chart(fig_bt_p, width="stretch")

            st.caption(
                "Note: Tree-based Random Forest cannot extrapolate beyond the historical training target ceiling (~$214K revenue / ~$111K profit) during strong upward growth, explaining its negative test R² compared to Linear Regression."
            )
            render_data_table(fc_res.input_df, height="auto")
    except Exception as exc:
        st.error(f"Forecast inference failed: {exc}")

# =============================================================================
# TAB C: CUSTOMER SEGMENTATION STUDIO
# =============================================================================
with tab_seg:
    try:
        seg_data = compute_segmentation_overview()
    except Exception as exc:
        st.error(f"Could not load Customer Segmentation pipeline/data: {exc}")
        st.stop()

    render_kpi_row(
        [
            {
                "label": "Clusters (K-Means)",
                "value": str(seg_data["n_clusters"]),
                "delta": "log1p + StandardScaler + KMeans(n_init=10)",
                "accent": "cyan",
            },
            {
                "label": "Segmented Customers",
                "value": format_number(seg_data["total_customers"]),
                "delta": "Complete-order RFM cohort",
                "accent": "violet",
            },
            {
                "label": "Silhouette Score",
                "value": f"{seg_data['silhouette_score']:.4f}",
                "delta": f"Inertia: {seg_data['inertia']:,.1f}",
                "accent": "emerald",
            },
            {
                "label": "PCA 2D Variance Explained",
                "value": format_percent(seg_data["pca_total_variance"], 1, is_ratio=True),
                "delta": f"PC1 {seg_data['pca_variance_ratio'][0]:.1%} · PC2 {seg_data['pca_variance_ratio'][1]:.1%}",
                "accent": "amber",
            },
        ]
    )

    st.markdown("<div style='height:0.65rem;'></div>", unsafe_allow_html=True)

    summary_df = seg_data["summary"]
    rfm_df = seg_data["rfm"]

    render_section_header(
        "Cluster Profiles & Behavioral Statistics",
        "Descriptions derived strictly from observed cluster RFM means",
    )
    render_data_table(summary_df, height="auto")

    s1, s2 = st.columns([1.35, 1.0], gap="medium")
    with s1:
        render_chart_header(
            "2D PCA Cluster Projection (log1p + StandardScaler RFM Space)",
            "Showing 6,000 stratified sample points + exact K-Means cluster centroids",
        )
        sample_rfm = rfm_df.sample(n=min(6000, len(rfm_df)), random_state=42).copy()
        sample_rfm["ClusterLabel"] = "Cluster " + sample_rfm["Cluster"].astype(str)

        fig_pca = px.scatter(
            sample_rfm,
            x="PCA1",
            y="PCA2",
            color="ClusterLabel",
            color_discrete_sequence=PALETTE[:4],
            opacity=0.55,
            hover_data=["Recency", "Frequency", "Monetary"],
            render_mode="svg",
        )
        centroids = seg_data["centroids_pca"]
        fig_pca.add_trace(
            go.Scatter(
                x=centroids[:, 0],
                y=centroids[:, 1],
                mode="markers+text",
                name="Cluster Centroids",
                text=[f"C{i}" for i in range(len(centroids))],
                textposition="top center",
                textfont=dict(color="#F1F5F9", size=12),
                marker=dict(
                    symbol="diamond",
                    size=13,
                    color="#F1F5F9",
                    line=dict(color="#080A0F", width=2),
                ),
            )
        )
        style_plotly_figure(fig_pca, height=400, x_title="PCA Component 1", y_title="PCA Component 2")
        st.plotly_chart(fig_pca, width="stretch")

    with s2:
        render_chart_header(
            "Cluster Size & Total Revenue Contribution",
            "Customer count vs total monetary value per cluster",
        )
        fig_sz = go.Figure()
        fig_sz.add_trace(
            go.Bar(
                x=["Cluster " + str(c) for c in summary_df["Cluster"]],
                y=summary_df["Customers"],
                name="Customers",
                marker_color=PALETTE[0],
            )
        )
        fig_sz.add_trace(
            go.Bar(
                x=["Cluster " + str(c) for c in summary_df["Cluster"]],
                y=summary_df["Avg_Monetary"],
                name="Avg Monetary ($)",
                marker_color=PALETTE[1],
                yaxis="y2",
            )
        )
        fig_sz.update_layout(
            barmode="group",
            yaxis2=dict(
                title="Avg Monetary ($)",
                overlaying="y",
                side="right",
                showgrid=False,
                tickfont=dict(color="#94A3B8"),
            ),
        )
        style_plotly_figure(fig_sz, height=400, y_title="Customers")
        st.plotly_chart(fig_sz, width="stretch")

    # Interactive Customer Cluster Assignment
    render_section_header(
        "Interactive Customer Cluster Assignment",
        "Assign a new customer RFM profile using the exact saved K-Means pipeline",
    )
    a_col1, a_col2 = st.columns([1.0, 1.2], gap="large")
    with a_col1:
        with st.form("cluster_assign_form"):
            rfm_rec = st.number_input(
                "Recency (days since last completed order)",
                min_value=0,
                value=30,
                step=1,
            )
            rfm_freq = st.number_input(
                "Frequency (completed orders)",
                min_value=1,
                value=2,
                step=1,
            )
            rfm_mon = st.number_input(
                "Monetary (total completed spend $)",
                min_value=0.0,
                value=175.0,
                step=10.0,
                format="%.2f",
            )
            submitted_seg = st.form_submit_button(
                "Assign Customer Cluster", type="primary", width="stretch"
            )

    with a_col2:
        try:
            assign_res = assign_customer_cluster(
                recency=float(rfm_rec),
                frequency=float(rfm_freq),
                monetary=float(rfm_mon),
            )
            if submitted_seg:
                st.toast(f"Assigned to Cluster {assign_res.cluster_id}.", icon="✅")
            render_cluster_assignment_card(
                cluster_id=assign_res.cluster_id,
                pca_1=assign_res.pca_1,
                pca_2=assign_res.pca_2,
                distance=assign_res.distance_to_centroid,
                profile_summary=assign_res.profile_summary,
            )
        except Exception as exc:
            st.error(f"Cluster assignment failed: {exc}")
