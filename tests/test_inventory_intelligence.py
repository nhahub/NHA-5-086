"""Unit and integration tests for Inventory Intelligence service and UI."""

from __future__ import annotations

from unittest.mock import patch

import pandas as pd
import pytest

from streamlit_app.services.database import DatabaseQueryError
from streamlit_app.services.inventory_service import (
    DEFAULT_LOW_STOCK_THRESHOLD,
    classify_stock_status,
    get_inventory_availability_trend,
    get_inventory_by_category_and_brand,
    get_inventory_by_distribution_center,
    get_inventory_filter_options,
    get_inventory_kpis,
    get_product_stock_distribution_and_extremes,
    query_inventory_details,
)


class TestStockStatusClassification:
    def test_classify_out_of_stock(self):
        assert classify_stock_status(0) == "Out of Stock"
        assert classify_stock_status(-3) == "Out of Stock"
        assert classify_stock_status(None) == "Out of Stock"
        assert classify_stock_status(float("nan")) == "Out of Stock"

    def test_classify_low_and_in_stock_with_threshold(self):
        assert classify_stock_status(1, DEFAULT_LOW_STOCK_THRESHOLD) == "Low Stock"
        assert classify_stock_status(5, DEFAULT_LOW_STOCK_THRESHOLD) == "Low Stock"
        assert classify_stock_status(6, DEFAULT_LOW_STOCK_THRESHOLD) == "In Stock"
        assert classify_stock_status(8, low_stock_threshold=10) == "Low Stock"
        assert classify_stock_status(11, low_stock_threshold=10) == "In Stock"

    def test_classify_rejects_invalid_threshold(self):
        with pytest.raises(ValueError, match="low_stock_threshold"):
            classify_stock_status(5, low_stock_threshold=0)


class TestInventoryServiceEdgeCasesAndErrors:
    def test_empty_dataset_kpis_returns_zeros(self):
        get_inventory_kpis.clear()
        with patch(
            "streamlit_app.services.inventory_service.run_query",
            return_value=pd.DataFrame(),
        ):
            kpis = get_inventory_kpis(low_stock_threshold=5)
        assert kpis["total_inventory_items"] == 0
        assert kpis["available_stock"] == 0
        assert kpis["out_of_stock_products"] == 0
        assert kpis["low_stock_products"] == 0
        assert kpis["inventory_cost_value"] == 0.0
        assert kpis["sold_pct"] == 0.0

    def test_invalid_threshold_rejected(self):
        with pytest.raises(ValueError, match="low_stock_threshold"):
            get_inventory_kpis(low_stock_threshold=0)

    def test_database_error_propagates_cleanly(self):
        get_inventory_kpis.clear()
        with patch(
            "streamlit_app.services.inventory_service.run_query",
            side_effect=DatabaseQueryError("db offline"),
        ):
            with pytest.raises(DatabaseQueryError, match="db offline"):
                get_inventory_kpis(low_stock_threshold=5)


@pytest.mark.integration
class TestInventoryWarehouseQueries:
    def test_filter_options_and_kpis_accuracy(self):
        opts = get_inventory_filter_options()
        assert len(opts["distribution_centers"]) == 10
        assert len(opts["departments"]) >= 2
        assert len(opts["categories"]) >= 10
        assert len(opts["brands"]) > 0

        kpis = get_inventory_kpis(low_stock_threshold=5)
        assert kpis["total_inventory_items"] == 487901
        assert kpis["available_stock"] == 306949
        assert kpis["sold_items"] == 180952
        assert kpis["total_products"] == 29120
        assert kpis["out_of_stock_products"] == 66
        assert kpis["low_stock_products"] > 0
        assert kpis["inventory_cost_value"] > 0
        assert kpis["inventory_retail_value"] >= kpis["inventory_cost_value"]

    def test_distribution_center_and_category_brand_analytics(self):
        dc_df = get_inventory_by_distribution_center()
        assert len(dc_df) == 10
        assert int(dc_df["in_stock_items"].sum()) == 306949
        assert int(dc_df["total_items"].sum()) == 487901

        cat_df, brand_df = get_inventory_by_category_and_brand()
        assert not cat_df.empty
        assert not brand_df.empty
        assert int(cat_df["available_stock"].sum()) == 306949

    def test_stock_extremes_trend_and_paginated_details(self):
        dist_df, highest_df, lowest_df = get_product_stock_distribution_and_extremes(
            low_stock_threshold=5, limit=10
        )
        assert not dist_df.empty
        assert len(highest_df) == 10
        assert len(lowest_df) == 10
        assert highest_df["available_qty"].iloc[0] >= highest_df["available_qty"].iloc[-1]
        assert lowest_df["available_qty"].iloc[0] == 0
        assert lowest_df["inventory_status"].iloc[0] == "Out of Stock"

        trend_df = get_inventory_availability_trend()
        assert not trend_df.empty
        assert "cumulative_available_stock" in trend_df.columns

        page_df, total = query_inventory_details(
            low_stock_threshold=5,
            status_filter=("Out of Stock",),
            page=1,
            page_size=25,
        )
        assert total == 66
        assert len(page_df) == 25
        assert set(page_df["inventory_status"].unique()) == {"Out of Stock"}

    def test_non_matching_search_returns_empty_gracefully(self):
        page_df, total = query_inventory_details(
            search_text="__nonexistent_sku_xyz_999__",
            page=1,
            page_size=25,
        )
        assert total == 0
        assert page_df.empty
