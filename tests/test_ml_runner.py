"""Tests for depi_project.ml.runner and Airflow DAG ML/dbt integration."""

from __future__ import annotations

import ast
import json
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from depi_project.ml import runner

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class TestEnsureMlModels:
    def test_skips_retraining_when_artifacts_exist(self):
        with patch.object(runner, "_run_profit_exporter") as mock_export:
            res = runner.ensure_ml_models(force_retrain=False)

        assert res["retrained"] is False
        assert res["missing_exported_before"] == []
        mock_export.assert_not_called()

    def test_retrains_when_force_retrain_true(self):
        with patch.object(runner, "_run_profit_exporter") as mock_export:
            res = runner.ensure_ml_models(force_retrain=True)

        assert res["retrained"] is True
        mock_export.assert_called_once()

    def test_retrains_when_exported_profit_artifact_missing(self, tmp_path, monkeypatch):
        monkeypatch.setattr(runner, "LR_PROFIT_PATH", tmp_path / "missing_lr.joblib")
        with patch.object(runner, "_run_profit_exporter") as mock_export:
            res = runner.ensure_ml_models(force_retrain=False)

        assert res["retrained"] is True
        assert "lr_profit" in res["missing_exported_before"]
        mock_export.assert_called_once()

    def test_raises_when_core_mlflow_artifact_missing(self, tmp_path, monkeypatch):
        monkeypatch.setattr(runner, "CHURN_MODEL_PATH", tmp_path / "missing.pkl")
        with pytest.raises(FileNotFoundError, match="churn_model"):
            runner.ensure_ml_models(force_retrain=False)


class TestRunMlPredictions:
    @pytest.mark.integration
    def test_runs_batch_predictions_from_gold(self, tmp_path):
        summary = runner.run_ml_predictions(output_dir=tmp_path)

        assert summary["churn"]["customers_scored"] > 0
        assert 0.0 <= summary["churn"]["predicted_churn_rate"] <= 1.0
        assert summary["churn"]["threshold"] == pytest.approx(runner.get_churn_threshold())

        assert summary["forecasting"]["backtest_months"] == 8
        nfc = summary["forecasting"]["next_month_forecast"]
        assert nfc["lr_revenue_pred"] > 0
        assert nfc["rf_revenue_pred"] > 0

        assert summary["segmentation"]["customers_segmented"] == 27337
        assert len(summary["segmentation"]["cluster_counts"]) == 4

        summary_file = tmp_path / "latest_ml_summary.json"
        assert summary_file.exists()
        assert json.loads(summary_file.read_text())["segmentation"]["customers_segmented"] == 27337
        assert (tmp_path / "churn_predictions.parquet").exists()
        assert (tmp_path / "forecast_backtest.parquet").exists()
        assert (tmp_path / "segmentation_predictions.parquet").exists()
        assert len(pd.read_parquet(tmp_path / "forecast_backtest.parquet")) == 8


class TestAirflowDagDefinition:
    def test_dag_file_parses_and_defines_expected_chain(self):
        dag_path = PROJECT_ROOT / "airflow" / "dags" / "depi_etl_dag.py"
        source = dag_path.read_text(encoding="utf-8")
        ast.parse(source)

        assert "notebook_tasks >> check >> load >> gold >> dbt_run >> dbt_test >> ml_ensure >> ml_predict" in source
        assert "kafka" not in source.lower()
        assert "send_to_kafka" not in source
        assert "read_from_kafka" not in source
        assert '"/opt/airflow/dbt_venv/bin/dbt"' in source
        assert '"/opt/airflow/ml_venv/bin/python"' in source
