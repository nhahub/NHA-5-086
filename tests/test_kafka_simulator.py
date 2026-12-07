"""Unit & integration tests for continuous Kafka Event Simulator, Controller, and Consumer."""

from __future__ import annotations

from collections import namedtuple
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError

from depi_project.streaming.common import (
    SIMULATOR_CONSUMER_GROUP,
    SIMULATOR_TOPIC,
    SIM_AGG,
    SIM_MESSAGES,
    SIM_RUNS,
    ensure_simulator_objects,
    run_with_deadlock_retry,
)
from depi_project.streaming.simulator_consumer import (
    SimulatorConsumerService,
    transform_events_to_hourly_rows,
)
from depi_project.streaming.simulator_controller import (
    SimulatorController,
    serialize_simulated_events,
)
from depi_project.streaming.simulator_state import (
    SimulationConflictError,
    get_active_simulation,
    get_simulation_by_id,
    get_simulation_message_counts,
    request_pause_simulation,
    request_resume_simulation,
    request_start_simulation,
    request_stop_simulation,
)


class _FakeFuture:
    def __init__(self, topic: str, partition: int, offset: int):
        self._meta = SimpleNamespace(topic=topic, partition=partition, offset=offset)

    def get(self, timeout=None):
        return self._meta


class _FakeKafkaProducer:
    """In-memory mock KafkaProducer preserving topic, key, value, and offsets."""

    def __init__(self, bootstrap_servers: str = "mock:9092"):
        self.bootstrap_servers = bootstrap_servers
        self.sent: list[dict] = []
        self.flushed = 0
        self.closed = False

    def send(self, topic: str, key: str, value: dict):
        offset = len(self.sent)
        self.sent.append({"topic": topic, "key": key, "value": value, "partition": 0, "offset": offset})
        return _FakeFuture(topic, 0, offset)

    def flush(self):
        self.flushed += 1

    def close(self):
        self.closed = True


class _FakeKafkaConsumer:
    """In-memory mock KafkaConsumer backed by a list of published records."""

    def __init__(self, records_queue: list[dict]):
        self.records_queue = records_queue
        self.commits = 0
        self.closed = False

    def poll(self, timeout_ms: int = 500, max_records: int = 200):
        if not self.records_queue:
            return {}
        batch = self.records_queue[:max_records]
        del self.records_queue[:max_records]
        tp = namedtuple("TopicPartition", ["topic", "partition"])(SIMULATOR_TOPIC, 0)
        msgs = [
            SimpleNamespace(
                offset=item["offset"],
                partition=item["partition"],
                value=item["value"],
            )
            for item in batch
        ]
        return {tp: msgs}

    def commit(self):
        self.commits += 1

    def close(self):
        self.closed = True


def _sample_events_df(start_id: int, count: int) -> pd.DataFrame:
    base = pd.Timestamp("2020-01-14T15:00:00Z")
    rows = []
    for i in range(count):
        eid = start_id + i
        rows.append(
            {
                "id": str(eid),
                "user_id": "100",
                "sequence_number": 1,
                "session_id": f"sess-{eid}",
                "created_at": base + pd.Timedelta(seconds=i * 10),
                "ip_address": "127.0.0.1",
                "city": "Austin",
                "state": "Texas",
                "postal_code": "78701",
                "browser": "Chrome",
                "traffic_source": "Adwords",
                "uri": "/cart",
                "event_type": "cart",
                "user_type": "Registered",
            }
        )
    return pd.DataFrame(rows)


def _mock_gold_dims():
    dim_date = pd.DataFrame(
        [{"date_key": 20200114, "full_date": datetime(2020, 1, 14).date()}]
    )
    dim_profile = pd.DataFrame(
        [
            {
                "event_profile_key": 7,
                "event_type": "cart",
                "browser": "Chrome",
                "traffic_source": "Adwords",
            }
        ]
    )
    return dim_date, dim_profile


class TestSimulatorPureTransformations:
    def test_simulator_isolation_config(self):
        assert SIMULATOR_TOPIC == "thelook.events.simulated"
        assert SIMULATOR_CONSUMER_GROUP == "depi-events-simulator"
        assert SIMULATOR_CONSUMER_GROUP != "depi-events-hourly"

    def test_serialize_preserves_event_timestamp_and_tags_published_at(self):
        df = _sample_events_df(100, 3)
        pub_time = datetime(2026, 12, 6, 18, 0, 0, tzinfo=timezone.utc)
        recs = serialize_simulated_events(df, simulation_id="sim-abc", published_at=pub_time)
        assert len(recs) == 3
        assert recs[0]["is_simulated"] is True
        assert recs[0]["simulation_id"] == "sim-abc"
        assert recs[0]["message_id"] == "sim-abc:100"
        assert recs[0]["event_timestamp"] == recs[0]["created_at"]
        assert recs[0]["published_at"] == pub_time.isoformat()
        assert recs[0]["event_timestamp"] != recs[0]["published_at"]
        assert len({r["message_id"] for r in recs}) == 3

    def test_transform_events_reuses_gold_dimensions_and_rejects_unmatched(self):
        dim_date, dim_profile = _mock_gold_dims()
        df = _sample_events_df(1, 2)
        recs = serialize_simulated_events(df, simulation_id="sim-1")
        rows = transform_events_to_hourly_rows(recs, dim_date, dim_profile)
        assert rows == [{"date_key": 20200114, "hour": 15, "event_profile_key": 7, "event_count": 2}]

        bad_rec = dict(recs[0], event_type="unknown_bad_type")
        with pytest.raises(ValueError, match="event_profile_key"):
            transform_events_to_hourly_rows([bad_rec], dim_date, dim_profile)


@pytest.mark.integration
class TestSimulatorControllerAndConsumerPostgresIntegration:
    """Tests continuous controller/consumer lifecycle against PostgreSQL with mocked Kafka."""

    @pytest.fixture
    def clean_sim_run(self):
        from depi_project.dbconnection.connection import get_engine

        engine = get_engine()
        ensure_simulator_objects(engine)
        created_ids: list[str] = []

        active = get_active_simulation(engine)
        if active is not None:
            pytest.skip(f"Active simulation {active['simulation_id']} is running; skipping mutating test.")

        yield engine, created_ids

        if created_ids:
            with engine.begin() as conn:
                for sid in created_ids:
                    conn.execute(text(f"DELETE FROM {SIM_MESSAGES} WHERE simulation_id = :sid"), {"sid": sid})
                    conn.execute(text(f"DELETE FROM {SIM_RUNS} WHERE simulation_id = :sid"), {"sid": sid})

    def test_concurrent_simulation_prevention(self, clean_sim_run):
        engine, created_ids = clean_sim_run
        run1 = request_start_simulation(engine)
        created_ids.append(run1["simulation_id"])

        with pytest.raises(SimulationConflictError, match="already"):
            request_start_simulation(engine)

        request_stop_simulation(engine, run1["simulation_id"])

    def test_continuous_streaming_pause_resume_checkpoint_and_dedup(self, clean_sim_run):
        engine, created_ids = clean_sim_run
        fake_producer = _FakeKafkaProducer()
        dataset = _sample_events_df(5000, 6)

        def fake_fetch(eng, cursor=None, limit=25, src_table="silver.events"):
            if cursor is None or cursor[1] is None:
                return dataset.iloc[:limit].copy()
            last_id = int(cursor[1])
            remaining = dataset[dataset["id"].astype(int) > last_id]
            return remaining.iloc[:limit].copy()

        run = request_start_simulation(engine)
        sid = run["simulation_id"]
        created_ids.append(sid)

        ctrl = SimulatorController(
            engine=engine,
            stream_chunk_size=3,
            idle_poll_interval=0.05,
            producer_factory=lambda _bs: fake_producer,
        )

        with patch("depi_project.streaming.simulator_controller.fetch_next_events", side_effect=fake_fetch):
            # Tick 1 streams first 3 events
            res1 = ctrl.run_once()
            assert res1["action"] == "sent"
            assert res1["sent_count"] == 3
            assert len(fake_producer.sent) == 3
            assert fake_producer.sent[0]["topic"] == SIMULATOR_TOPIC

            # Pause signal -> transitions to paused preserving checkpoint
            request_pause_simulation(engine, sid)
            res_pause = ctrl.run_once()
            assert res_pause["action"] == "paused"
            paused_run = get_simulation_by_id(engine, sid)
            assert paused_run["status"] == "paused"
            assert paused_run["last_event_id"] == "5002"

            # While paused, run_once does not publish
            res_wait = ctrl.run_once()
            assert res_wait["action"] == "paused_wait"
            assert len(fake_producer.sent) == 3

            # Resume -> sends remaining 3 without duplicates
            request_resume_simulation(engine, sid)
            res2 = ctrl.run_once()
            assert res2["action"] == "sent"
            assert res2["sent_count"] == 6
            sent_event_ids = [item["value"]["id"] for item in fake_producer.sent]
            assert sent_event_ids == ["5000", "5001", "5002", "5003", "5004", "5005"]

            # Next tick detects dataset exhaustion -> completed
            res3 = ctrl.run_once()
            assert res3["action"] == "completed"
            assert get_simulation_by_id(engine, sid)["status"] == "completed"

        # Verify Sent vs Consumed vs Processed before Consumer runs
        counts_before = get_simulation_message_counts(engine, sid)
        assert counts_before["total_sent_records"] == 6
        assert counts_before["total_consumed_records"] == 0
        assert counts_before["total_processed_records"] == 0

        with engine.connect() as conn:
            before_cnt = conn.execute(
                text(
                    f"SELECT COALESCE(SUM(event_count), 0) FROM {SIM_AGG} "
                    "WHERE date_key = 20200114 AND hour = 15 AND event_profile_key = 7"
                )
            ).scalar() or 0

        # Run Consumer with duplicate redelivery of all 6 messages
        duplicate_delivery = list(fake_producer.sent) + list(fake_producer.sent)
        fake_consumer = _FakeKafkaConsumer(duplicate_delivery)
        svc = SimulatorConsumerService(
            engine=engine,
            max_records=6,
            consumer_factory=lambda **_kw: fake_consumer,
        )
        with patch("depi_project.streaming.simulator_consumer.load_gold_dimensions", return_value=_mock_gold_dims()):
            c_res1 = svc.run_once()
            assert c_res1["consumed"] == 6
            assert c_res1["processed"] == 6
            assert c_res1["deduped"] == 0

            c_res2 = svc.run_once()
            assert c_res2["consumed"] == 6
            assert c_res2["processed"] == 0
            assert c_res2["deduped"] == 6

        counts_after = get_simulation_message_counts(engine, sid)
        assert counts_after["total_sent_records"] == 6
        assert counts_after["total_consumed_records"] == 6
        assert counts_after["total_processed_records"] == 6

        with engine.begin() as conn:
            after_cnt = conn.execute(
                text(
                    f"SELECT COALESCE(SUM(event_count), 0) FROM {SIM_AGG} "
                    "WHERE date_key = 20200114 AND hour = 15 AND event_profile_key = 7"
                )
            ).scalar() or 0
            assert after_cnt - before_cnt == 6
            if before_cnt == 0:
                conn.execute(
                    text(
                        f"DELETE FROM {SIM_AGG} "
                        "WHERE date_key = 20200114 AND hour = 15 AND event_profile_key = 7"
                    )
                )
            else:
                conn.execute(
                    text(
                        f"UPDATE {SIM_AGG} SET event_count = :cnt "
                        "WHERE date_key = 20200114 AND hour = 15 AND event_profile_key = 7"
                    ),
                    {"cnt": before_cnt},
                )

    def test_stop_and_startup_recovery(self, clean_sim_run):
        engine, created_ids = clean_sim_run
        fake_producer = _FakeKafkaProducer()
        small_dataset = _sample_events_df(9000, 4)

        def fake_fetch(eng, cursor=None, limit=25, src_table="silver.events"):
            if cursor is None or cursor[1] is None:
                return small_dataset.iloc[:limit].copy()
            last_id = int(cursor[1])
            rem = small_dataset[small_dataset["id"].astype(int) > last_id]
            return rem.iloc[:limit].copy()

        run = request_start_simulation(engine)
        sid = run["simulation_id"]
        created_ids.append(sid)

        ctrl = SimulatorController(
            engine=engine,
            stream_chunk_size=2,
            idle_poll_interval=0.05,
            producer_factory=lambda _bs: fake_producer,
        )

        with patch("depi_project.streaming.simulator_controller.fetch_next_events", side_effect=fake_fetch):
            r1 = ctrl.run_once()
            assert r1["action"] == "sent"
            assert r1["sent"] == 2

            # Simulate container restart recovery while running
            ctrl.recover_on_startup()
            recovered = get_simulation_by_id(engine, sid)
            assert recovered["status"] == "running"

            # Stop simulation cleanly
            request_stop_simulation(engine, sid)
            r_stop = ctrl.run_once()
            assert r_stop["action"] == "stopped"
            assert get_simulation_by_id(engine, sid)["status"] == "stopped"


class TestDeadlockPreventionAndReadOnlyDashboard:
    """Verify PostgreSQL deadlock fixes, read-only dashboard queries, and Airflow decoupling."""

    @pytest.mark.integration
    def test_dashboard_snapshot_executes_select_queries_only(self):
        from streamlit_app.services.database import get_db_engine
        from streamlit_app.services.simulator_service import get_simulator_dashboard_snapshot

        engine = get_db_engine()
        executed_sql: list[str] = []

        def _capture_sql(conn, cursor, statement, parameters, context, executemany):
            executed_sql.append(statement.strip())

        event.listen(engine, "before_cursor_execute", _capture_sql)
        try:
            for _ in range(5):
                snap = get_simulator_dashboard_snapshot()
        finally:
            event.remove(engine, "before_cursor_execute", _capture_sql)

        assert executed_sql, "Expected dashboard snapshot to run SQL queries"
        forbidden_keywords = ("ALTER ", "CREATE ", "DROP ", "INSERT ", "UPDATE ", "DELETE ", "TRUNCATE ")
        for stmt in executed_sql:
            upper_stmt = stmt.lstrip("(").upper()
            assert not upper_stmt.startswith(forbidden_keywords), (
                f"Dashboard snapshot executed non-read-only SQL: {stmt[:120]}"
            )
            assert "ALTER TABLE" not in upper_stmt

        for key in (
            "topic",
            "consumer_group",
            "heartbeats",
            "all_counts",
            "last_published_at",
            "last_consumed_at",
            "last_processed_event",
        ):
            assert key in snap

    @pytest.mark.integration
    def test_ensure_simulator_objects_skips_ddl_when_already_initialized(self):
        from depi_project.dbconnection.connection import get_engine

        engine = get_engine()
        ensure_simulator_objects(engine)

        executed_sql: list[str] = []

        def _capture_sql(conn, cursor, statement, parameters, context, executemany):
            executed_sql.append(statement.strip())

        event.listen(engine, "before_cursor_execute", _capture_sql)
        try:
            ensure_simulator_objects(engine)
        finally:
            event.remove(engine, "before_cursor_execute", _capture_sql)

        for stmt in executed_sql:
            upper_stmt = stmt.upper()
            assert "ALTER TABLE" not in upper_stmt, f"Unexpected ALTER TABLE: {stmt}"
            assert "CREATE TABLE" not in upper_stmt, f"Unexpected CREATE TABLE: {stmt}"
            assert "CREATE UNIQUE INDEX" not in upper_stmt, f"Unexpected CREATE INDEX: {stmt}"
            assert "CREATE INDEX" not in upper_stmt, f"Unexpected CREATE INDEX: {stmt}"

    @pytest.mark.integration
    def test_concurrent_ensure_simulator_objects_thread_safe(self):
        import concurrent.futures
        from depi_project.dbconnection.connection import get_engine

        engine = get_engine()
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            futures = [pool.submit(ensure_simulator_objects, engine) for _ in range(12)]
            for fut in futures:
                fut.result(timeout=15)

    def test_run_with_deadlock_retry_bounded_and_never_swallows_errors(self):
        mock_engine = MagicMock()
        mock_conn = MagicMock()
        mock_engine.begin.return_value.__enter__.return_value = mock_conn
        mock_engine.begin.return_value.__exit__.return_value = False

        deadlock_orig = type("DeadlockDetected", (Exception,), {"pgcode": "40P01"})(
            "deadlock detected"
        )
        deadlock_err = OperationalError("INSERT ...", {}, deadlock_orig)

        calls = {"n": 0}

        def _flaky_then_ok(conn):
            calls["n"] += 1
            if calls["n"] < 3:
                raise deadlock_err
            return "ok"

        assert run_with_deadlock_retry(mock_engine, _flaky_then_ok, max_retries=3, base_delay=0.0) == "ok"
        assert calls["n"] == 3

        # Exhausted retries must re-raise rather than silently ignoring DB errors
        def _always_deadlock(conn):
            raise deadlock_err

        with pytest.raises(OperationalError, match="deadlock detected"):
            run_with_deadlock_retry(mock_engine, _always_deadlock, max_retries=2, base_delay=0.0)

        # Non-deadlock OperationalError must not be retried
        other_orig = type("ConnectionFailure", (Exception,), {"pgcode": "08006"})("connection lost")
        other_err = OperationalError("SELECT 1", {}, other_orig)
        other_calls = {"n": 0}

        def _non_deadlock(conn):
            other_calls["n"] += 1
            raise other_err

        with pytest.raises(OperationalError, match="connection lost"):
            run_with_deadlock_retry(mock_engine, _non_deadlock, max_retries=3, base_delay=0.0)
        assert other_calls["n"] == 1

    @pytest.mark.integration
    def test_controller_singleton_lock_commits_advisory_lock_transaction(self):
        from depi_project.dbconnection.connection import get_engine

        engine = get_engine()
        ctrl = SimulatorController(engine=engine)
        try:
            ctrl.acquire_singleton_lock()
            assert ctrl._lock_conn is not None
            assert not ctrl._lock_conn.in_transaction()
        finally:
            ctrl.release_singleton_lock()

    def test_airflow_dag_decoupled_from_simulator_and_kafka(self):
        dag_path = Path(__file__).resolve().parents[1] / "airflow" / "dags" / "depi_etl_dag.py"
        src = dag_path.read_text(encoding="utf-8")
        assert "simulator_controller" not in src
        assert "simulator_consumer" not in src
        assert "simulator_state" not in src
        assert "thelook.events.simulated" not in src
        assert "depi_project.streaming" not in src
        assert "send_to_kafka" not in src
        assert "read_from_kafka" not in src
        assert "kafka" not in src.lower()
        assert "notebook_tasks >> check >> load >> gold >> dbt_run >> dbt_test >> ml_ensure >> ml_predict" in src
