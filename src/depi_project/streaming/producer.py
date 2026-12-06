import json

import pandas as pd
from kafka import KafkaProducer
from sqlalchemy import text

from depi_project.dbconnection.connection import get_engine
from depi_project.streaming.common import (
    BATCH_SIZE, BOOTSTRAP, SRC, STATE, TOPIC, ensure_objects,
)


def get_cursor(engine):
    with engine.connect() as conn:
        return conn.execute(
            text(f"SELECT last_created_at, last_id FROM {STATE} WHERE name = 'producer'")
        ).first()


def save_cursor(engine, ts, last_id):
    with engine.begin() as conn:
        conn.execute(
            text(f"""
                INSERT INTO {STATE} (name, last_created_at, last_id)
                VALUES ('producer', :ts, :id)
                ON CONFLICT (name) DO UPDATE
                SET last_created_at = EXCLUDED.last_created_at,
                    last_id = EXCLUDED.last_id"""),
            {"ts": ts, "id": last_id},
        )


def main():
    engine = get_engine()
    ensure_objects(engine)
    cursor = get_cursor(engine)

    if cursor is None:
        query = text(
            f"SELECT * FROM {SRC} WHERE created_at IS NOT NULL "
            f"ORDER BY created_at, id LIMIT :n"
        )
        params = {"n": BATCH_SIZE}
    else:
        query = text(
            f"SELECT * FROM {SRC} WHERE created_at IS NOT NULL "
            f"AND (created_at, id) > (:ts, :id) ORDER BY created_at, id LIMIT :n"
        )
        params = {"ts": cursor[0], "id": cursor[1], "n": BATCH_SIZE}

    with engine.connect() as conn:
        df = pd.read_sql(query, conn, params=params)

    if df.empty:
        print("producer: nothing new to send")
        return

    records = json.loads(df.to_json(orient="records", date_format="iso"))
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        acks="all",
        retries=3,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    for rec in records:
        producer.send(TOPIC, key=str(rec["id"]), value=rec)
    producer.flush()
    producer.close()

    # move the cursor only after Kafka confirmed the whole batch
    save_cursor(engine, df["created_at"].iloc[-1].to_pydatetime(), str(df["id"].iloc[-1]))
    print(
        f"producer: sent {len(records):,} events "
        f"({df['created_at'].iloc[0]} to {df['created_at'].iloc[-1]})"
    )


if __name__ == "__main__":
    main()
