"""Tests for depi_project.etl.silver.load_script module."""

from unittest.mock import MagicMock, patch

import pandas as pd

from depi_project.etl.silver.load_script import (
    CHUNK_SIZE,
    SCHEMA,
    TABLES,
    load_table,
    main,
)


# =============================================================================
# Helpers
# =============================================================================


def _make_engine(last_id=None, has_table=True):
    """Build a mocked SQLAlchemy engine + connection."""
    mock_conn = MagicMock()
    mock_conn.execute.return_value.scalar.return_value = last_id

    mock_engine = MagicMock()
    mock_engine.begin.return_value.__enter__ = MagicMock(return_value=mock_conn)
    mock_engine.begin.return_value.__exit__ = MagicMock(return_value=False)

    mock_inspector = MagicMock()
    mock_inspector.has_table.return_value = has_table

    return mock_engine, mock_conn, mock_inspector


def _write_parquet(tmp_path, name, rows):
    file = tmp_path / name
    pd.DataFrame(rows).to_parquet(file, index=False)
    return file


# =============================================================================
# Configuration
# =============================================================================


class TestConfiguration:
    def test_schema_is_silver(self):
        assert SCHEMA == "silver"

    def test_tables_mapping_is_complete(self):
        assert TABLES == {
            "distribution_centers": "id",
            "users": "id",
            "products": "id",
            "inventory_items": "id",
            "orders": "order_id",
            "order_items": "id",
            "events": "id",
        }


# =============================================================================
# load_table
# =============================================================================


class TestLoadTable:
    def test_skips_when_parquet_is_missing(self, tmp_path, monkeypatch, capsys):
        monkeypatch.setattr(
            "depi_project.etl.silver.load_script.PARQUET_DIR", tmp_path
        )
        engine, _, _ = _make_engine()

        load_table(engine, "users", "id")

        assert "parquet file not found" in capsys.readouterr().out
        engine.begin.assert_not_called()

    def test_skips_when_there_are_no_new_rows(
        self, tmp_path, monkeypatch, capsys
    ):
        _write_parquet(tmp_path, "users.parquet", {"id": [1, 2, 3]})
        monkeypatch.setattr(
            "depi_project.etl.silver.load_script.PARQUET_DIR", tmp_path
        )
        engine, _, inspector = _make_engine(last_id=10)

        with patch(
            "depi_project.etl.silver.load_script.inspect",
            return_value=inspector,
        ), patch("pandas.DataFrame.to_sql") as mock_to_sql:
            load_table(engine, "users", "id")

        assert "no new rows" in capsys.readouterr().out
        mock_to_sql.assert_not_called()

    def test_loads_everything_on_first_run(self, tmp_path, monkeypatch, capsys):
        _write_parquet(tmp_path, "users.parquet", {"id": [2, 1, 3]})
        monkeypatch.setattr(
            "depi_project.etl.silver.load_script.PARQUET_DIR", tmp_path
        )
        engine, _, inspector = _make_engine(last_id=None, has_table=False)

        with patch(
            "depi_project.etl.silver.load_script.inspect",
            return_value=inspector,
        ), patch("pandas.DataFrame.to_sql", autospec=True) as mock_to_sql:
            load_table(engine, "users", "id")

        assert "loaded 3 rows" in capsys.readouterr().out
        kwargs = mock_to_sql.call_args.kwargs
        assert mock_to_sql.call_args.args[1] == "users"
        assert kwargs["schema"] == "silver"
        assert kwargs["if_exists"] == "append"
        assert kwargs["index"] is False
        assert kwargs["chunksize"] == CHUNK_SIZE
        assert kwargs["method"] == "multi"

    def test_loads_only_rows_after_the_last_id(
        self, tmp_path, monkeypatch, capsys
    ):
        _write_parquet(tmp_path, "users.parquet", {"id": [1, 2, 3, 4, 5]})
        monkeypatch.setattr(
            "depi_project.etl.silver.load_script.PARQUET_DIR", tmp_path
        )
        engine, _, inspector = _make_engine(last_id=3)

        with patch(
            "depi_project.etl.silver.load_script.inspect",
            return_value=inspector,
        ), patch("pandas.DataFrame.to_sql", autospec=True) as mock_to_sql:
            load_table(engine, "users", "id")

        loaded_df = mock_to_sql.call_args.args[0]
        assert loaded_df["id"].tolist() == [4, 5]
        assert "loaded 2 rows" in capsys.readouterr().out

    def test_deduplicates_on_primary_key_keeping_last(
        self, tmp_path, monkeypatch
    ):
        _write_parquet(
            tmp_path,
            "users.parquet",
            {"id": [1, 1, 2, 3], "name": ["old", "new", "b", "c"]},
        )
        monkeypatch.setattr(
            "depi_project.etl.silver.load_script.PARQUET_DIR", tmp_path
        )
        engine, _, inspector = _make_engine(last_id=None, has_table=False)

        with patch(
            "depi_project.etl.silver.load_script.inspect",
            return_value=inspector,
        ), patch("pandas.DataFrame.to_sql", autospec=True) as mock_to_sql:
            load_table(engine, "users", "id")

        loaded_df = mock_to_sql.call_args.args[0]
        assert len(loaded_df) == 3
        assert loaded_df.loc[loaded_df["id"] == 1, "name"].item() == "new"

    def test_sorts_batch_by_primary_key(self, tmp_path, monkeypatch):
        _write_parquet(
            tmp_path, "orders.parquet", {"order_id": ["c", "a", "b"]}
        )
        monkeypatch.setattr(
            "depi_project.etl.silver.load_script.PARQUET_DIR", tmp_path
        )
        engine, _, inspector = _make_engine(last_id=None, has_table=False)

        with patch(
            "depi_project.etl.silver.load_script.inspect",
            return_value=inspector,
        ), patch("pandas.DataFrame.to_sql", autospec=True) as mock_to_sql:
            load_table(engine, "orders", "order_id")

        loaded_df = mock_to_sql.call_args.args[0]
        assert loaded_df["order_id"].tolist() == ["a", "b", "c"]

    def test_uses_the_correct_max_query(
        self, tmp_path, monkeypatch
    ):
        _write_parquet(tmp_path, "orders.parquet", {"order_id": ["a"]})
        monkeypatch.setattr(
            "depi_project.etl.silver.load_script.PARQUET_DIR", tmp_path
        )
        engine, conn, inspector = _make_engine(last_id="a")

        with patch(
            "depi_project.etl.silver.load_script.inspect",
            return_value=inspector,
        ), patch("pandas.DataFrame.to_sql"):
            load_table(engine, "orders", "order_id")

        sql = str(conn.execute.call_args.args[0])
        assert sql == "SELECT MAX(order_id) FROM silver.orders"

    def test_does_not_query_max_when_table_is_new(
        self, tmp_path, monkeypatch
    ):
        _write_parquet(tmp_path, "users.parquet", {"id": [1]})
        monkeypatch.setattr(
            "depi_project.etl.silver.load_script.PARQUET_DIR", tmp_path
        )
        engine, conn, inspector = _make_engine(has_table=False)

        with patch(
            "depi_project.etl.silver.load_script.inspect",
            return_value=inspector,
        ), patch("pandas.DataFrame.to_sql"):
            load_table(engine, "users", "id")

        inspector.has_table.assert_called_once_with("users", schema="silver")
        conn.execute.assert_not_called()

    def test_skip_message_when_file_becomes_empty(
        self, tmp_path, monkeypatch, capsys
    ):
        _write_parquet(tmp_path, "users.parquet", {"id": [1, 2]})
        monkeypatch.setattr(
            "depi_project.etl.silver.load_script.PARQUET_DIR", tmp_path
        )
        engine, _, inspector = _make_engine(last_id=2)

        with patch(
            "depi_project.etl.silver.load_script.inspect",
            return_value=inspector,
        ), patch("pandas.DataFrame.to_sql") as mock_to_sql:
            load_table(engine, "users", "id")

        assert "no new rows" in capsys.readouterr().out
        mock_to_sql.assert_not_called()


# =============================================================================
# main
# =============================================================================


class TestMain:
    def test_creates_silver_schema(self):
        engine, conn, _ = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.get_engine",
            return_value=engine,
        ), patch("depi_project.etl.silver.load_script.load_table"), patch(
            "depi_project.etl.silver.load_script.text"
        ) as mock_text:
            main()

        mock_text.assert_called_once_with("CREATE SCHEMA IF NOT EXISTS silver")
        conn.execute.assert_called_once()

    def test_loads_every_configured_table(self):
        engine, _, _ = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.get_engine",
            return_value=engine,
        ), patch(
            "depi_project.etl.silver.load_script.load_table"
        ) as mock_load:
            main()

        assert mock_load.call_count == len(TABLES)
        loaded = [(call.args[1], call.args[2]) for call in mock_load.call_args_list]
        assert loaded == list(TABLES.items())

    def test_uses_a_single_transaction_for_schema_creation(self):
        engine, _, _ = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.get_engine",
            return_value=engine,
        ), patch("depi_project.etl.silver.load_script.load_table"):
            main()

        engine.begin.assert_called_once()
        engine.begin.return_value.__exit__.assert_called_once()
