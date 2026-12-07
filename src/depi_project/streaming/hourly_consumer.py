"""Shared hourly event consumer for the live and rebuild pipelines.

Both ``consumer.py`` and ``rebuild_consumer.py`` aggregate Kafka events into
``gold.fact_stream_events_hourly`` and persist their read position in
``stream.state``. They differ only in the Kafka consumer group and the state
row name, so the implementation lives here once and each entry point passes
its own values.
"""

import json

import pandas as pd
from kafka import KafkaConsumer
from sqlalchemy import text

from depi_project.dbconnection.connection import get_engine
from depi_project.streaming.common import (
    AGG,
    BOOTSTRAP,
    STATE,
    TOPIC,
    ensure_objects,
)

UPSERT_AGG = text(f"""
    INSERT INTO {AGG}
        (date_key, hour, event_profile_key, event_count)
    VALUES
        (:date_key, :hour, :event_profile_key, :event_count)
    ON CONFLICT (date_key, hour, event_profile_key)
    DO UPDATE SET
        event_count = {AGG}.event_count + EXCLUDED.event_count
""")


def get_last_offset(engine, state_name: str):
    """Return the last committed Kafka offset for ``state_name`` (-1 if none)."""
    with engine.connect() as conn:
        row = conn.execute(
            text(f"SELECT last_offset FROM {STATE} WHERE name = '{state_name}'")
        ).first()

    return row[0] if row and row[0] is not None else -1


def _upsert_offset_sql(state_name: str):
    return text(f"""
        INSERT INTO {STATE} (name, last_offset)
        VALUES ('{state_name}', :off)
        ON CONFLICT (name)
        DO UPDATE SET last_offset = EXCLUDED.last_offset
    """)


def run(state_name: str, group_id: str) -> None:
    """Consume new Kafka events and add them to the hourly Gold aggregate.

    ``state_name`` identifies the offset row in ``stream.state`` and
    ``group_id`` is the Kafka consumer group used for committed offsets.
    """
    engine = get_engine()
    ensure_objects(engine)

    last_offset = get_last_offset(engine, state_name)

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=10_000,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )

    messages = [(m.offset, m.value) for m in consumer]
    new = [(offset, value) for offset, value in messages if offset > last_offset]

    if not new:
        consumer.close()
        print("consumer: nothing new to process")
        return

    df = pd.DataFrame([value for _, value in new])

    # Convert timestamps to UTC
    df["created_at"] = pd.to_datetime(df["created_at"], utc=True)

    df["event_date"] = df["created_at"].dt.date
    df["hour"] = df["created_at"].dt.hour

    # Load existing Gold dimensions
    with engine.connect() as conn:
        dim_date = pd.read_sql(
            text("SELECT date_key, full_date FROM gold.dim_date"),
            conn,
        )

        dim_profile = pd.read_sql(
            text("""
                SELECT
                    event_profile_key,
                    event_type,
                    browser,
                    traffic_source
                FROM gold.dim_event_profile
            """),
            conn,
        )

    # Match events with date dimension
    df = df.merge(
        dim_date,
        left_on="event_date",
        right_on="full_date",
        how="left",
        validate="many_to_one",
    )

    # Match events with event profile dimension
    df = df.merge(
        dim_profile,
        on=["event_type", "browser", "traffic_source"],
        how="left",
        validate="many_to_one",
        suffixes=("", "_dim"),
    )

    # Never silently discard unmatched records
    if df["date_key"].isna().any():
        raise ValueError("Some events have no matching date_key")

    if df["event_profile_key"].isna().any():
        raise ValueError("Some events have no matching event_profile_key")

    # Aggregate by date, hour and event profile
    agg = (
        df.groupby(["date_key", "hour", "event_profile_key"])
        .size()
        .reset_index(name="event_count")
    )

    rows = [
        {
            "date_key": int(r.date_key),
            "hour": int(r.hour),
            "event_profile_key": int(r.event_profile_key),
            "event_count": int(r.event_count),
        }
        for r in agg.itertuples()
    ]

    max_offset = max(offset for offset, _ in new)

    # Save aggregation and offset atomically
    with engine.begin() as conn:
        conn.execute(UPSERT_AGG, rows)
        conn.execute(_upsert_offset_sql(state_name), {"off": max_offset})

    # Commit Kafka offsets only after database transaction succeeds
    consumer.commit()
    consumer.close()

    print(
        f"consumer: processed {len(new):,} events " f"into {len(rows):,} hourly groups"
    )
