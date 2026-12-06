import sys
from pathlib import Path

import pandas as pd
from sqlalchemy import inspect, text

PROJECT_ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from depi_project.dbconnection.connection import get_engine

PARQUET_DIR = PROJECT_ROOT / "cleaned_data"
SCHEMA = "silver"
CHUNK_SIZE = 10_000

TABLES = {
    "distribution_centers": "id",
    "users": "id",
    "products": "id",
    "inventory_items": "id",
    "orders": "order_id",
    "order_items": "id",
    "events": "id",
}


def load_table(engine, table, pk):
    file = PARQUET_DIR / f"{table}.parquet"
    if not file.exists():
        print(f"{table}: parquet file not found, skipped")
        return

    df = pd.read_parquet(file)
    df = df.drop_duplicates(subset=pk, keep="last")

    with engine.begin() as conn:
        last_id = None
        if inspect(conn).has_table(table, schema=SCHEMA):
            last_id = conn.execute(
                text(f"SELECT MAX({pk}) FROM {SCHEMA}.{table}")
            ).scalar()

        if last_id is not None:
            df = df[df[pk] > last_id]

        if df.empty:
            print(f"{table}: no new rows")
            return

        df.sort_values(pk).to_sql(
            table,
            conn,
            schema=SCHEMA,
            if_exists="append",
            index=False,
            chunksize=CHUNK_SIZE,
            method="multi",
        )
        print(f"{table}: loaded {len(df):,} rows (after {pk} {last_id})")


def main():
    engine = get_engine()
    with engine.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}"))

    for table, pk in TABLES.items():
        load_table(engine, table, pk)


if __name__ == "__main__":
    main()
