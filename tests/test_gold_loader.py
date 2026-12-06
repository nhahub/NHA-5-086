"""Tests for depi_project.etl.gold.loader module."""

from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from sqlalchemy.exc import OperationalError, ProgrammingError

from depi_project.etl.gold.loader import (
    GoldDataLoadError,
    load_ml_datasets,
    load_order_items,
    load_orders,
    load_products,
    load_users,
)


def _make_mock_engine():
    mock_conn = MagicMock()
    mock_engine = MagicMock()
    mock_engine.connect.return_value.__enter__ = MagicMock(return_value=mock_conn)
    mock_engine.connect.return_value.__exit__ = MagicMock(return_value=False)
    return mock_engine, mock_conn


class TestGoldLoaderQueries:
    """Tests for individual Gold schema loader functions."""

    def test_load_users_queries_gold_and_parses_created_at(self):
        mock_engine, _ = _make_mock_engine()
        sample_df = pd.DataFrame(
            {
                "id": ["1"],
                "full_name": ["Alice"],
                "age": [30],
                "gender": ["F"],
                "traffic_source": ["Search"],
                "created_at": ["2021-01-15"],
            }
        )

        with patch("depi_project.etl.gold.loader.pd.read_sql", return_value=sample_df) as mock_read_sql:
            result = load_users(engine=mock_engine)

        query_text = str(mock_read_sql.call_args[0][0].text)
        assert "gold.dim_user" in query_text
        assert "gold.dim_date" in query_text
        assert "user_key <> -1" in query_text
        assert pd.api.types.is_datetime64_any_dtype(result["created_at"])
        assert str(result["created_at"].dt.tz) == "UTC"

    def test_load_orders_queries_vw_orders_and_parses_dates(self):
        mock_engine, _ = _make_mock_engine()
        sample_df = pd.DataFrame(
            {
                "order_id": ["10"],
                "user_id": ["1"],
                "status": ["Complete"],
                "created_at": ["2021-02-01"],
                "returned_at": [None],
                "shipped_at": ["2021-02-02"],
                "delivered_at": ["2021-02-05"],
                "num_of_item": [2],
            }
        )

        with patch("depi_project.etl.gold.loader.pd.read_sql", return_value=sample_df) as mock_read_sql:
            result = load_orders(engine=mock_engine)

        query_text = str(mock_read_sql.call_args[0][0].text)
        assert "gold.vw_orders" in query_text
        for col in ("created_at", "returned_at", "shipped_at", "delivered_at"):
            assert pd.api.types.is_datetime64_any_dtype(result[col])
            assert str(result[col].dt.tz) == "UTC"

    def test_load_order_items_queries_fact_sales_and_casts_price(self):
        mock_engine, _ = _make_mock_engine()
        sample_df = pd.DataFrame(
            {
                "id": ["100"],
                "order_id": ["10"],
                "user_id": ["1"],
                "product_id": ["50"],
                "inventory_item_id": ["200"],
                "status": ["Complete"],
                "sale_price": ["29.99"],
            }
        )

        with patch("depi_project.etl.gold.loader.pd.read_sql", return_value=sample_df) as mock_read_sql:
            result = load_order_items(engine=mock_engine)

        query_text = str(mock_read_sql.call_args[0][0].text)
        assert "gold.fact_sales" in query_text
        assert "gold.dim_user" in query_text
        assert "gold.dim_product" in query_text
        assert result["sale_price"].dtype == float

    def test_load_products_queries_dim_product_and_excludes_unknown(self):
        mock_engine, _ = _make_mock_engine()
        sample_df = pd.DataFrame(
            {
                "id": ["50"],
                "cost": ["10.5"],
                "category": ["Swim"],
                "name": ["Shorts"],
                "brand": ["BrandA"],
                "retail_price": ["25.0"],
                "department": ["Men"],
            }
        )

        with patch("depi_project.etl.gold.loader.pd.read_sql", return_value=sample_df) as mock_read_sql:
            result = load_products(engine=mock_engine)

        query_text = str(mock_read_sql.call_args[0][0].text)
        assert "gold.dim_product" in query_text
        assert "product_key <> -1" in query_text
        assert result["cost"].dtype == float
        assert result["retail_price"].dtype == float

    @patch("depi_project.etl.gold.loader.get_engine")
    def test_load_ml_datasets_reuses_get_engine(self, mock_get_engine):
        mock_engine, _ = _make_mock_engine()
        mock_get_engine.return_value = mock_engine

        side_effects = [
            pd.DataFrame({"id": ["1"], "created_at": ["2021-01-01"]}),
            pd.DataFrame({"order_id": ["10"], "created_at": ["2021-02-01"]}),
            pd.DataFrame({"id": ["100"], "sale_price": [12.0]}),
            pd.DataFrame({"id": ["50"], "cost": [5.0], "retail_price": [12.0]}),
        ]
        with patch("depi_project.etl.gold.loader.pd.read_sql", side_effect=side_effects):
            users, orders, order_items, products = load_ml_datasets()

        assert len(users) == 1
        assert len(orders) == 1
        assert len(order_items) == 1
        assert len(products) == 1
        assert mock_get_engine.call_count == 4


class TestGoldLoaderErrorHandling:
    """Tests for connection errors and missing Gold tables/views."""

    def test_connection_error_raises_clear_gold_error(self):
        mock_engine = MagicMock()
        mock_engine.connect.side_effect = OperationalError(
            "SELECT 1", {}, Exception("connection refused")
        )

        with pytest.raises(GoldDataLoadError, match="Could not connect to PostgreSQL"):
            load_orders(engine=mock_engine)

    def test_missing_table_or_view_raises_clear_gold_error(self):
        mock_engine, _ = _make_mock_engine()
        pg_orig = MagicMock(pgcode="42P01")
        prog_err = ProgrammingError(
            "SELECT * FROM gold.vw_orders", {}, pg_orig
        )
        db_err = pd.errors.DatabaseError("relation \"gold.vw_orders\" does not exist")
        db_err.__cause__ = prog_err

        with patch("depi_project.etl.gold.loader.pd.read_sql", side_effect=db_err):
            with pytest.raises(GoldDataLoadError, match="gold.vw_orders"):
                load_orders(engine=mock_engine)
