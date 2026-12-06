import os

from sqlalchemy import text

TOPIC = os.getenv("KAFKA_TOPIC", "thelook.events")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
BATCH_SIZE = int(os.getenv("STREAM_BATCH_SIZE", 100000))

SRC = "silver.events"
AGG = "gold.fact_stream_events_hourly"
STATE = "stream.state"


def ensure_objects(engine):
    """Create the schemas and streaming state table if missing."""
    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS stream"))

        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS stream.state (
                name            text PRIMARY KEY,
                last_created_at timestamptz,
                last_id         text,
                last_offset     bigint
            )
        """))
