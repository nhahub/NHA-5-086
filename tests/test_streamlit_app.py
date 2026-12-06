"""Validation, ML parity, SQL service, and Streamlit page smoke tests for Project Genesis."""

from __future__ import annotations

import math
from pathlib import Path

import numpy as np
import pytest
from streamlit.testing.v1 import AppTest

from streamlit_app.services.airflow_service import (
    check_airflow_api_status,
    get_dbt_run_metadata,
    get_parquet_staging_inventory,
    get_warehouse_inventory_and_freshness,
    parse_airflow_local_logs,
)
from streamlit_app.services.churn_service import (
    CHURN_FEATURES,
    CHURN_THRESHOLD,
    load_churn_model,
    predict_churn,
)
from streamlit_app.services.data_service import (
    get_bi_filter_options,
    get_bi_summary_and_monthly,
    get_executive_kpis,
    get_gold_columns,
    list_gold_objects,
    query_gold_explorer,
)
from streamlit_app.services.database import check_db_health
from streamlit_app.services.forecasting_service import (
    FORECAST_FEATURES,
    get_forecast_backtest_and_history,
    load_forecast_models,
    predict_forecast,
)
from streamlit_app.services.segmentation_service import (
    assign_customer_cluster,
    compute_segmentation_overview,
    load_segmentation_pipeline,
)
from streamlit_app.utils.validation import (
    validate_churn_inputs,
    validate_forecast_inputs,
    validate_rfm_inputs,
)

PAGES_DIR = Path(__file__).resolve().parents[1] / "streamlit_app" / "pages"


class TestValidation:
    def test_churn_validation_auto_aov_and_nan_gap(self):
        out = validate_churn_inputs(
            recency=10,
            total_orders=4,
            total_items=6,
            total_spent=200.0,
            avg_order_value=None,
            category_diversity=3,
            avg_purchase_gap=None,
            account_age=180,
        )
        assert out["Avg_Order_Value"] == pytest.approx(50.0)
        assert math.isnan(out["Avg_Purchase_Gap"])

    def test_churn_validation_rejects_zero_orders(self):
        with pytest.raises(ValueError, match="Total_Orders"):
            validate_churn_inputs(10, 0, 1, 50.0, None, 1, None, 10)

    def test_forecast_validation_auto_rolling_means_and_quarter(self):
        out = validate_forecast_inputs(
            revenue_lags=(300.0, 200.0, 100.0),
            profit_lags=(150.0, 100.0, 50.0),
            orders_lags=(30.0, 20.0, 10.0),
            units_lags=(45.0, 30.0, 15.0),
            month_number=5,
        )
        assert out["Monthly_Revenue_Rolling_Mean_3"] == pytest.approx(200.0)
        assert out["Monthly_Profit_Rolling_Mean_3"] == pytest.approx(100.0)
        assert out["Monthly_Orders_Rolling_Mean_3"] == pytest.approx(20.0)
        assert out["Monthly_Units_Sold_Rolling_Mean_3"] == pytest.approx(30.0)
        assert out["Quarter"] == 2

    def test_forecast_validation_rejects_invalid_month(self):
        with pytest.raises(ValueError, match="Month_Number"):
            validate_forecast_inputs(
                (1.0, 1.0, 1.0),
                (1.0, 1.0, 1.0),
                (1.0, 1.0, 1.0),
                (1.0, 1.0, 1.0),
                month_number=13,
            )

    def test_rfm_validation_rejects_zero_frequency(self):
        with pytest.raises(ValueError, match="Frequency"):
            validate_rfm_inputs(recency=10, frequency=0, monetary=50.0)


class TestMLInferenceAndParity:
    def test_churn_model_loads_and_preserves_threshold_and_features(self):
        model = load_churn_model()
        assert list(model.feature_names_in_) == CHURN_FEATURES
        assert CHURN_THRESHOLD == pytest.approx(0.491)

        res = predict_churn(
            recency=45,
            total_orders=1,
            total_items=1,
            total_spent=59.99,
            avg_order_value=None,
            category_diversity=1,
            avg_purchase_gap=None,
            account_age=120,
        )
        assert res.threshold == pytest.approx(0.491)
        assert 0.0 <= res.churn_probability <= 1.0
        assert res.churn_probability + res.active_probability == pytest.approx(1.0)
        assert res.predicted_class == (1 if res.churn_probability >= 0.491 else 0)

    def test_forecast_models_match_notebook_backtest(self):
        models = load_forecast_models()
        for key in ("lr_revenue", "rf_revenue", "lr_profit", "rf_profit"):
            assert list(models[key].feature_names_in_) == FORECAST_FEATURES

        eval_df, meta = get_forecast_backtest_and_history()
        assert meta["total_months"] == 37
        assert meta["train_months"] == 29
        assert meta["test_months"] == 8

        # Exact Cell 12 notebook outputs for Linear Regression & Random Forest Revenue
        expected_lr_rev = [
            246284.05, 269983.57, 285828.11, 315733.13,
            361493.58, 381016.29, 406760.39, 483311.42,
        ]
        expected_rf_rev = [
            213786.37, 213786.37, 213786.37, 207556.35,
            207556.35, 207556.35, 207831.78, 208273.77,
        ]
        assert np.allclose(np.round(eval_df["LR_Revenue_Pred"].values, 2), expected_lr_rev)
        assert np.allclose(np.round(eval_df["RF_Revenue_Pred"].values, 2), expected_rf_rev)

        # Single-row manual forecast matches first backtest row
        r0 = eval_df.iloc[0]
        single = predict_forecast(
            revenue_lags=(r0["Monthly_Revenue_Lag_1"], r0["Monthly_Revenue_Lag_2"], r0["Monthly_Revenue_Lag_3"]),
            profit_lags=(r0["Monthly_Profit_Lag_1"], r0["Monthly_Profit_Lag_2"], r0["Monthly_Profit_Lag_3"]),
            orders_lags=(r0["Monthly_Orders_Lag_1"], r0["Monthly_Orders_Lag_2"], r0["Monthly_Orders_Lag_3"]),
            units_lags=(r0["Monthly_Units_Sold_Lag_1"], r0["Monthly_Units_Sold_Lag_2"], r0["Monthly_Units_Sold_Lag_3"]),
            month_number=int(r0["Month_Number"]),
        )
        assert single.lr_revenue == pytest.approx(float(r0["LR_Revenue_Pred"]))
        assert single.rf_revenue == pytest.approx(float(r0["RF_Revenue_Pred"]))
        assert single.lr_profit == pytest.approx(float(r0["LR_Profit_Pred"]))
        assert single.rf_profit == pytest.approx(float(r0["RF_Profit_Pred"]))

    def test_segmentation_pipeline_matches_mlflow_metrics_and_assigns(self):
        pipe = load_segmentation_pipeline()
        assert pipe.named_steps["kmeans"].n_clusters == 4

        overview = compute_segmentation_overview()
        assert overview["total_customers"] == 27337
        assert overview["silhouette_score"] == pytest.approx(0.3908950347963179, rel=1e-4)
        assert len(overview["summary"]) == 4

        res = assign_customer_cluster(recency=25, frequency=2, monetary=220.0)
        assert 0 <= res.cluster_id < 4
        assert math.isfinite(res.pca_1) and math.isfinite(res.pca_2)


class TestDatabaseAndObservabilityServices:
    def test_postgres_health_and_kpis(self):
        health = check_db_health()
        assert health["connected"] is True
        assert health["database"] == "depi_db"

        kpis = get_executive_kpis()
        assert kpis["total_orders"] == 124923
        assert kpis["total_customers"] == 100000
        assert kpis["total_products"] == 29120
        assert kpis["total_revenue"] > 10_000_000

    def test_data_explorer_discovery_pagination_and_guard(self):
        objs = list_gold_objects()
        assert len(objs) == 20
        assert "vw_orders" in objs["object_name"].values

        cols = get_gold_columns("vw_orders")
        assert "order_id" in cols["column_name"].values

        df_p1, total = query_gold_explorer(
            table_name="fact_events",
            selected_columns=["event_id", "session_id", "sequence_number"],
            sort_column="event_id",
            sort_direction="ASC",
            page=1,
            page_size=25,
        )
        assert len(df_p1) == 25
        assert total > 2_000_000

        with pytest.raises(ValueError, match="Unknown gold object"):
            get_gold_columns("nonexistent; DROP TABLE gold.fact_sales")

    def test_bi_filtered_query(self):
        opts = get_bi_filter_options()
        totals, monthly = get_bi_summary_and_monthly(
            start_date=opts["min_date"],
            end_date=opts["max_date"],
            departments=("Women",),
            categories=(),
            brands=(),
            statuses=("Complete",),
        )
        assert totals["total_orders"] > 0
        assert not monthly.empty

    def test_observability_services(self):
        api_status = check_airflow_api_status()
        assert "api_available" in api_status

        runs_df, tasks_df = parse_airflow_local_logs()
        assert not runs_df.empty
        assert not tasks_df.empty

        dbt_meta = get_dbt_run_metadata()
        assert dbt_meta["available"] is True
        assert len(dbt_meta["results"]) == 10

        pq_df = get_parquet_staging_inventory()
        assert len(pq_df) >= 7

        inv = get_warehouse_inventory_and_freshness()
        assert inv["health"]["connected"] is True
        assert set(["bronze", "silver", "gold", "stream"]).issubset(set(inv["schemas"]))


class TestStreamlitPagesRender:
    def test_entrypoint_app_renders_without_exception(self):
        app_path = PAGES_DIR.parent / "app.py"
        at = AppTest.from_file(str(app_path), default_timeout=20)
        at.run()
        assert not at.exception, f"app.py raised exceptions: {at.exception}"

    @pytest.mark.parametrize(
        "page_file",
        [
            "01_Command_Center.py",
            "02_Data_Explorer.py",
            "03_Business_Intelligence.py",
            "04_Machine_Learning_Lab.py",
            "05_Pipeline_Architecture.py",
            "06_Pipeline_Monitoring.py",
        ],
    )
    def test_page_renders_without_exception(self, page_file: str):
        at = AppTest.from_file(str(PAGES_DIR / page_file), default_timeout=20)
        at.run()
        assert not at.exception, f"{page_file} raised exceptions: {at.exception}"
