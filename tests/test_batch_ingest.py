"""Tests for the optimized batched ingest path.

Covers:
* samples-table write statement budget (<= 12 for a 1000-reading batch,
  retention pruning included);
* every reading (even equal values) keeps its own sample id and every issued
  alert/recovery points at the sample that actually triggered it;
* batched ingest is equivalent to one-by-one ingest, including the shadow
  state of a pending trial;
* a rule activation racing a batch is snapshotted at lock acquisition, so the
  whole batch is evaluated against one rule in request order;
* any mid-batch failure rolls back samples, events, episodes and the trial
  shadow progress together.
"""

from __future__ import annotations

import os
import re
import sqlite3
import sys
import threading

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from alertsvc import db as dbmod  # noqa: E402
from alertsvc.app import create_app  # noqa: E402


SAMPLE_INSERT_RE = re.compile(r"^\s*INSERT\s+INTO\s+samples\b", re.IGNORECASE)
SAMPLE_DELETE_RE = re.compile(r"^\s*DELETE\s+FROM\s+samples\b", re.IGNORECASE)


class CountingConnection:
    """Counts write statements touching the samples table."""

    def __init__(self, real):
        self._real = real
        self.sample_writes = 0

    def execute(self, sql, params=()):
        if SAMPLE_INSERT_RE.match(sql) or SAMPLE_DELETE_RE.match(sql):
            self.sample_writes += 1
        return self._real.execute(sql, params)

    def __getattr__(self, name):
        return getattr(self._real, name)


class FaultInjector:
    def __init__(self, real, predicate):
        self._real = real
        self._predicate = predicate

    def execute(self, sql, params=()):
        if self._predicate(sql):
            raise sqlite3.OperationalError("injected failure: " + sql[:40])
        return self._real.execute(sql, params)

    def __getattr__(self, name):
        return getattr(self._real, name)


class MarkedConnection:
    """Transparent wrapper carrying a flag for test-only blocking hooks."""

    _is_batch_writer = True

    def __init__(self, real):
        self._real = real

    def execute(self, sql, params=()):
        return self._real.execute(sql, params)

    def __getattr__(self, name):
        return getattr(self._real, name)


@pytest.fixture()
def app(tmp_path):
    application = create_app(
        {
            "DATABASE": str(tmp_path / "batch.db"),
            "RETENTION": 100_000,
            "DEFAULT_THRESHOLD_MS": 500.0,
            "DEFAULT_CONSECUTIVE": 3,
        }
    )
    application.config["INIT_DB"]()
    application.config["TESTING"] = True
    return application


@pytest.fixture()
def conn(app):
    return dbmod.connect(app.config["DATABASE"])


def post_seq(client, values):
    res = client.post("/api/samples/seq", json={"values": values})
    assert res.status_code == 201, res.get_json()
    return res.get_json()


# ---------------------------------------------------------------------------
# Statement budget
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "retention,expect_pruned",
    [(100_000, False), (1000, False), (500, True)],
)
def test_1000_reading_batch_uses_at_most_12_samples_writes(
    app, conn, retention, expect_pruned
):
    counter = CountingConnection(conn)
    values = [900.0] * 1000
    results = dbmod.ingest_samples(
        counter, values, now=1000.0, retention=retention
    )
    # 10 chunked INSERTs (100 rows each) + exactly one retention DELETE.
    assert counter.sample_writes == 11
    assert counter.sample_writes <= 12
    assert len(results) == 1000
    kept = conn.execute("SELECT COUNT(*) AS n FROM samples").fetchone()["n"]
    assert kept == min(retention, 1000)
    assert expect_pruned is (kept == 500)


def test_write_budget_independent_of_events_and_pending_trial(app, conn):
    dbmod.create_trial(conn, 800.0, 2)
    # Repeated alert/recovery cycles plus shadow events for the pending trial.
    values = [820.0, 900.0, 950.0, 300.0] * 250
    counter = CountingConnection(conn)
    dbmod.ingest_samples(counter, values, now=1000.0, retention=100_000)
    assert counter.sample_writes == 11
    # The event-heavy path did write plenty of other rows, just not per-sample
    # statements against the samples table.
    assert conn.execute("SELECT COUNT(*) AS n FROM alert_events").fetchone()["n"] > 100
    assert conn.execute("SELECT COUNT(*) AS n FROM trial_events").fetchone()["n"] > 100


def test_chunk_boundary_counts(app, conn):
    counter = CountingConnection(conn)
    dbmod.ingest_samples(counter, [1.0], retention=100_000)
    assert counter.sample_writes == 2  # 1 insert + 1 retention delete
    counter = CountingConnection(conn)
    dbmod.ingest_samples(counter, [1.0] * 100, retention=100_000)
    assert counter.sample_writes == 2
    counter = CountingConnection(conn)
    dbmod.ingest_samples(counter, [1.0] * 101, retention=100_000)
    assert counter.sample_writes == 3
    counter = CountingConnection(conn)
    dbmod.ingest_samples(counter, [1.0] * 250, retention=100_000)
    assert counter.sample_writes == 4


# ---------------------------------------------------------------------------
# Per-reading identity and event correspondence
# ---------------------------------------------------------------------------


def test_equal_values_get_distinct_ids_and_events_match_real_samples(app, conn):
    # 1000 identical breaching readings: each gets its own id; only the third
    # triggers one alert and no recovery happens.
    body = post_seq(app.test_client(), [900.0] * 1000)
    results = body["results"]
    ids = [r["sample"]["id"] for r in results]
    assert ids == list(range(ids[0], ids[0] + 1000))
    assert len(set(ids)) == 1000
    alerting = [r for r in results if r["event"]]
    assert len(alerting) == 1
    alert = alerting[0]
    assert alert["event"]["kind"] == "alert"
    # The alert corresponds to the actual persisted sample number (3rd).
    assert alert["sample"]["id"] == ids[2]
    assert alert["event"]["sample_id"] == ids[2]

    rows = conn.execute("SELECT id, duration_ms FROM samples ORDER BY id").fetchall()
    assert [r["id"] for r in rows] == ids
    event = conn.execute("SELECT * FROM alert_events").fetchone()
    assert event["sample_id"] == ids[2]
    episode = conn.execute("SELECT * FROM alert_episodes").fetchone()
    assert episode["started_sample_id"] == ids[2]


def test_interleaved_events_inside_one_batch_reference_real_samples(app, conn):
    values = [900.0, 900.0, 900.0, 100.0, 900.0, 900.0, 900.0, 50.0]
    body = post_seq(app.test_client(), values)
    results = body["results"]
    kinds = [r["event"]["kind"] if r["event"] else None for r in results]
    assert kinds == [None, None, "alert", "recovery", None, None, "alert", "recovery"]

    # Each event points at the sample id returned for that exact reading.
    events = [r for r in results if r["event"]]
    assert [e["event"]["sample_id"] for e in events] == [
        results[2]["sample"]["id"],
        results[3]["sample"]["id"],
        results[6]["sample"]["id"],
        results[7]["sample"]["id"],
    ]
    db_events = conn.execute(
        "SELECT kind, sample_id FROM alert_events ORDER BY id"
    ).fetchall()
    assert [(e["kind"], e["sample_id"]) for e in db_events] == [
        ("alert", results[2]["sample"]["id"]),
        ("recovery", results[3]["sample"]["id"]),
        ("alert", results[6]["sample"]["id"]),
        ("recovery", results[7]["sample"]["id"]),
    ]
    episodes = conn.execute(
        "SELECT started_sample_id, ended_sample_id, end_cause"
        " FROM alert_episodes ORDER BY id"
    ).fetchall()
    assert [tuple(e) for e in episodes] == [
        (results[2]["sample"]["id"], results[3]["sample"]["id"], "below_threshold"),
        (results[6]["sample"]["id"], results[7]["sample"]["id"], "below_threshold"),
    ]


def test_batched_matches_one_by_one_with_and_without_trial(app, conn, monkeypatch):
    import random

    random.seed(7)
    for with_trial in (False, True):
        path = app.config["DATABASE"] + (".trial" if with_trial else ".plain")
        c_batch = dbmod.connect(path)
        dbmod.init_db(c_batch)
        c_single = dbmod.connect(path + ".ref")
        dbmod.init_db(c_single)
        if with_trial:
            dbmod.create_trial(c_batch, 800.0, 2)
            dbmod.create_trial(c_single, 800.0, 2)

        for _ in range(5):
            seq = [
                random.choice([50.0, 300.0, 500.0, 500.01, 760.0, 900.0, 1200.0])
                for _ in range(random.randint(1, 80))
            ]
            dbmod.ingest_samples(c_batch, seq, now=1.5)
            for value in seq:
                dbmod.ingest_samples(c_single, [value], now=1.5)

        def snap(connection):
            return {
                "samples": [
                    tuple(r)
                    for r in connection.execute(
                        "SELECT id, duration_ms, source FROM samples ORDER BY id"
                    ).fetchall()
                ],
                "events": [
                    tuple(r)
                    for r in connection.execute(
                        "SELECT kind, rule_version, episode_id, sample_id,"
                        " consecutive, cause FROM alert_events ORDER BY id"
                    ).fetchall()
                ],
                "episodes": [
                    tuple(r)
                    for r in connection.execute(
                        "SELECT rule_id, started_sample_id, ended_sample_id, end_cause"
                        " FROM alert_episodes ORDER BY id"
                    ).fetchall()
                ],
                "runtime": tuple(
                    connection.execute(
                        "SELECT rule_id, consecutive, in_alert, open_episode_id,"
                        " last_sample_id FROM runtime_state"
                    ).fetchone()
                ),
            }

        assert snap(c_batch) == snap(c_single)
        if with_trial:
            for table, cols in (
                ("trial_state", "rule_id, consecutive, in_alert, last_sample_id"),
                ("trial_events", "rule_id, kind, sample_id, duration_ms,"
                 " threshold_ms, consecutive, origin"),
                ("rules", "version, threshold_ms, consecutive, status,"
                 " preview_sample_count, shadow_sample_count, shadow_alert_count,"
                 " shadow_recovery_count, shadow_max_consecutive"),
            ):
                b = [tuple(r) for r in c_batch.execute(
                    f"SELECT {cols} FROM {table}").fetchall()]
                s = [tuple(r) for r in c_single.execute(
                    f"SELECT {cols} FROM {table}").fetchall()]
                assert b == s, table
        c_batch.close()
        c_single.close()


# ---------------------------------------------------------------------------
# Activation / ingest concurrency
# ---------------------------------------------------------------------------


def test_batch_pins_rule_snapshot_at_lock_acquisition(app, conn, monkeypatch):
    # Build history so v1 is alerting; create a stricter trial v2.
    dbmod.ingest_samples(conn, [900.0, 900.0, 900.0], now=1.0)
    trial = dbmod.create_trial(conn, 950.0, 3)
    trial_id = trial["rule"]["id"]

    path = app.config["DATABASE"]
    barrier = threading.Event()
    released = threading.Event()
    real_active_rule = dbmod.active_rule

    def blocking_active_rule(connection):
        rule = real_active_rule(connection)
        # Only block the writer thread, after BEGIN IMMEDIATE and the snapshot.
        if getattr(connection, "_is_batch_writer", False):
            barrier.set()
            if not released.wait(timeout=5):
                raise RuntimeError("barrier timeout")
        return rule

    monkeypatch.setattr(dbmod, "active_rule", blocking_active_rule)

    writer_holder: dict = {}
    error: list[BaseException] = []

    def worker():
        writer_conn = None
        try:
            # Built inside this thread: sqlite3 connections are bound to the
            # creating thread by default.
            writer_conn = MarkedConnection(dbmod.connect(path))
            writer_holder["conn"] = writer_conn
            # All 900ms readings breach v1 (500ms) but not v2 (950ms): if the
            # batch were split across rules, the issued events/state would
            # diverge from a single-rule evaluation.
            dbmod.ingest_samples(writer_conn, [900.0] * 5, now=2.0)
        except BaseException as exc:  # noqa: BLE001
            error.append(exc)
        finally:
            if writer_conn is not None:
                writer_conn.close()

    thread = threading.Thread(target=worker)
    thread.start()
    assert barrier.wait(timeout=5), "writer never reached the snapshot point"

    # The writer holds the write lock; a short-timeout connection cannot take
    # it immediately and fails instead of waiting out the whole barrier.
    probe = sqlite3.connect(path, timeout=0.1)
    with pytest.raises(sqlite3.OperationalError):
        probe.execute("BEGIN IMMEDIATE")
    probe.close()

    activated: dict = {}
    activate_error: list[BaseException] = []

    def activate_when_unlocked():
        # Built in this thread; busy_timeout blocks on the writer's lock, then
        # the activation runs immediately after the batch commits.
        activator_local = dbmod.connect(path)
        try:
            activated.update(dbmod.activate_trial(activator_local, trial_id))
        except BaseException as exc:  # noqa: BLE001
            activate_error.append(exc)
        finally:
            activator_local.close()

    activate_thread = threading.Thread(target=activate_when_unlocked)
    activate_thread.start()
    released.set()
    thread.join(timeout=5)
    activate_thread.join(timeout=5)
    assert not error
    assert not activate_error
    assert activated["transition"] in ("continued", "recovered")

    # The whole batch ran against v1: every live event issued by the batch is
    # version 1; the only v2 row, if present, is the activation transition
    # itself (cause=activation), never a per-sample event.
    batch_events = conn.execute(
        "SELECT rule_version, kind, cause, sample_id FROM alert_events ORDER BY id"
    ).fetchall()
    live = [r for r in batch_events if r["cause"] == "live"]
    assert all(r["rule_version"] == 1 for r in live)
    assert all(r["sample_id"] <= 8 for r in live)
    if activated["transition"] == "recovered":
        activation_events = [r for r in batch_events if r["cause"] == "activation"]
        assert len(activation_events) == 1
        assert activation_events[0]["rule_version"] == 2
    st = conn.execute("SELECT * FROM runtime_state").fetchone()
    assert st["rule_id"] == trial_id  # activation landed after the batch
    assert st["last_sample_id"] == conn.execute(
        "SELECT MAX(id) AS m FROM samples").fetchone()["m"]


def test_activation_that_commits_first_governs_the_whole_batch(app, conn):
    # v1 500x3 is alerting; trial v2 5000x3 is not alerting once activated.
    dbmod.ingest_samples(conn, [900.0, 900.0, 900.0], now=1.0)
    trial = dbmod.create_trial(conn, 5000.0, 3)
    result = dbmod.activate_trial(conn, trial["rule"]["id"])
    assert result["transition"] == "recovered"

    # After activation, a batch of 900ms readings does not breach v2 at all.
    body = post_seq(app.test_client(), [900.0] * 6)
    assert all(r["breached"] is False for r in body["results"])
    assert all(r["event"] is None for r in body["results"])
    st = conn.execute("SELECT * FROM runtime_state").fetchone()
    assert st["rule_id"] == trial["rule"]["id"]
    assert st["consecutive"] == 0 and st["in_alert"] == 0


# ---------------------------------------------------------------------------
# Atomic rollback
# ---------------------------------------------------------------------------


def test_mid_batch_failure_rolls_back_everything(app, conn):
    seq = [900.0, 900.0, 900.0, 100.0, 1200.0] * 4
    faulty = FaultInjector(
        conn,
        lambda sql: sql.lstrip().upper().startswith("INSERT INTO ALERT_EVENTS"),
    )
    with pytest.raises(sqlite3.OperationalError):
        dbmod.ingest_samples(faulty, seq, now=3.0)

    assert conn.execute("SELECT COUNT(*) AS n FROM samples").fetchone()["n"] == 0
    assert conn.execute("SELECT COUNT(*) AS n FROM alert_events").fetchone()["n"] == 0
    assert conn.execute(
        "SELECT COUNT(*) AS n FROM alert_episodes").fetchone()["n"] == 0
    st = conn.execute("SELECT * FROM runtime_state").fetchone()
    assert st["consecutive"] == 0 and st["in_alert"] == 0
    # Autoincrement sequence rolled back as well.
    conn.execute(
        "INSERT INTO samples (duration_ms, received_at, source) VALUES (1, 4, 'x')"
    )
    assert conn.execute("SELECT id FROM samples").fetchone()["id"] == 1


def test_failure_rolls_back_trial_shadow_progress(app, conn):
    dbmod.create_trial(conn, 800.0, 2)
    rule_before = conn.execute(
        "SELECT * FROM rules WHERE status = 'trial'"
    ).fetchone()
    faulty = FaultInjector(
        conn,
        lambda sql: sql.lstrip().upper().startswith("INSERT INTO TRIAL_EVENTS"),
    )
    with pytest.raises(sqlite3.OperationalError):
        dbmod.ingest_samples(faulty, [900.0, 900.0], now=6.0)

    assert conn.execute("SELECT COUNT(*) AS n FROM samples").fetchone()["n"] == 0
    assert conn.execute("SELECT COUNT(*) AS n FROM trial_events").fetchone()["n"] == 0
    rule_after = conn.execute(
        "SELECT * FROM rules WHERE status = 'trial'"
    ).fetchone()
    assert rule_after["shadow_sample_count"] == rule_before["shadow_sample_count"]
    ts = conn.execute("SELECT * FROM trial_state").fetchone()
    assert ts["consecutive"] == 0
