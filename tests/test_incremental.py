from __future__ import annotations

import threading
import time
from datetime import date
from typing import Iterator

import pytest

from incremental.consumer import STRATEGIES, Consumer, register_consumer
from incremental.db import connect, create_database
from incremental.load import run_load
from incremental.writer import Trip, TripWriter

TEST_DATABASE = "RebuildIncrementalProcessing_Test"
DAY = date(2026, 12, 1)
OLD_DAY = date(2026, 11, 20)


@pytest.fixture
def db() -> str:
    create_database(TEST_DATABASE)
    return TEST_DATABASE


@pytest.fixture
def writer(db: str) -> Iterator[TripWriter]:
    w = TripWriter(db, writer_id=1)
    yield w
    w.close()


def query(db: str, sql: str, *params: object) -> list[tuple]:
    conn = connect(db, autocommit=True)
    try:
        return [tuple(r) for r in conn.cursor().execute(sql, *params).fetchall()]
    finally:
        conn.close()


def consumer(db: str, strategy: str, isolation: str = "READ COMMITTED") -> Consumer:
    name = f"{strategy}-{isolation.lower().replace(' ', '-')}"
    register_consumer(db, name, strategy)
    return Consumer(db, name, isolation)


def mirror(db: str, c: Consumer) -> dict[int, tuple]:
    return {r[0]: r[1:] for r in query(
        db, "SELECT TripId, FareCents, Status, LastCommitId FROM dbo.Mirror WHERE ConsumerName = ?", c.name)}


def wait_until_blocked_or_done(db: str, spid: int, pull: threading.Thread) -> None:
    for _ in range(100):
        if not pull.is_alive() or query(
                db, "SELECT COUNT(*) FROM sys.dm_exec_requests WHERE blocking_session_id = ?", spid)[0][0]:
            return
        time.sleep(0.05)
    raise AssertionError("the pull neither finished nor reached the locked row")


def test_batch_upserts_rows_and_stamps_its_commit(db: str, writer: TripWriter) -> None:
    first = writer.write_batch([Trip(1, 1, DAY, 0, "requested"), Trip(2, 1, DAY, 0, "requested")])
    second = writer.write_batch([Trip(1, 1, DAY, 1500, "completed")])

    assert query(db, "SELECT TripId, FareCents, Status, LastCommitId FROM dbo.Trips ORDER BY TripId") == [
        (1, 1500, "completed", second), (2, 0, "requested", first)]
    assert query(db, "SELECT CommitId, RowCnt FROM dbo.Commits ORDER BY CommitId") == [(first, 2), (second, 1)]


def test_rolled_back_batch_leaves_no_rows_and_no_commit(db: str, writer: TripWriter) -> None:
    assert writer.write_batch([Trip(1, 1, DAY, 0, "requested")], commit=False) is None

    assert query(db, "SELECT COUNT(*) FROM dbo.Trips") == [(0,)]
    assert query(db, "SELECT COUNT(*) FROM dbo.Commits") == [(0,)]


@pytest.mark.parametrize("strategy", STRATEGIES)
def test_pull_returns_only_what_changed_since_the_last_pull(db: str, writer: TripWriter, strategy: str) -> None:
    c = consumer(db, strategy)
    writer.write_batch([Trip(1, 1, DAY, 0, "requested"), Trip(2, 2, DAY, 0, "requested")])

    assert {ch.trip_id for ch in c.pull()} == {1, 2}
    assert c.pull() == []

    writer.write_batch([Trip(2, 2, DAY, 900, "completed")])
    assert [(ch.trip_id, ch.fare) for ch in c.pull()] == [(2, 900)]
    c.close()


def test_tombstone_removes_the_trip_downstream(db: str, writer: TripWriter) -> None:
    c = consumer(db, "timeline")
    writer.write_batch([Trip(1, 1, DAY, 700, "completed")])
    c.pull()
    writer.write_batch([Trip(1, 1, DAY, 700, "completed", deleted=True)])
    c.pull()

    assert mirror(db, c) == {}
    assert query(db, "SELECT COUNT(*) FROM dbo.DailyTotals") == [(0,)]
    c.close()


def test_late_arrival_recomputes_only_its_group(db: str, writer: TripWriter) -> None:
    c = consumer(db, "timeline")
    writer.write_batch([Trip(1, 1, DAY, 500, "completed"), Trip(2, 2, DAY, 600, "completed"),
                        Trip(3, 1, OLD_DAY, 700, "completed")])
    c.pull()
    before = query(db, "SELECT GroupsRecomputed FROM dbo.Consumers")[0][0]

    writer.write_batch([Trip(4, 1, OLD_DAY, 800, "completed")])
    c.pull()

    assert query(db, "SELECT GroupsRecomputed FROM dbo.Consumers")[0][0] - before == 1
    assert query(db, "SELECT TripCnt, FareCents FROM dbo.DailyTotals WHERE CityId = 1 AND EventDate = ?",
                 OLD_DAY) == [(2, 1500)]
    assert query(db, "SELECT CityId, EventDate, TripCnt, CompletedCnt, FareCents FROM dbo.DailyTotals "
                     "EXCEPT SELECT CityId, EventDate, TripCnt, CompletedCnt, FareCents FROM dbo.DailyTotalsFull") == []
    c.close()


class HandWriter:
    """One commit written with single-row statements and left open until commit(). Lets a test interleave
    open transactions without a MERGE plan locking rows it doesn't change."""

    def __init__(self, db: str) -> None:
        self.conn = connect(db)
        self.cur = self.conn.cursor()
        self.spid = self.cur.execute("SELECT @@SPID").fetchval()
        self.commit_id = self.cur.execute("SELECT NEXT VALUE FOR dbo.CommitIds").fetchval()
        self.rows = 0

    def insert(self, trip_id: int) -> None:
        self.cur.execute("INSERT dbo.Trips (TripId, CityId, EventDate, FareCents, Status, IsDeleted, LastCommitId) "
                         "VALUES (?, 1, ?, 0, 'requested', 0, ?)", trip_id, DAY, self.commit_id)
        self.rows += 1

    def complete(self, trip_id: int, fare: int) -> None:
        self.cur.execute("UPDATE dbo.Trips SET FareCents = ?, Status = 'completed', LastCommitId = ? WHERE TripId = ?",
                         fare, self.commit_id, trip_id)
        self.rows += 1

    def commit(self) -> int:
        self.cur.execute("INSERT dbo.Commits (CommitId, WriterId, RowCnt, CommittedAt) VALUES (?, 9, ?, SYSUTCDATETIME())",
                         self.commit_id, self.rows)
        self.conn.commit()
        self.conn.close()
        return self.commit_id


@pytest.mark.parametrize("strategy, missed", [("naive", True), ("minactive", False), ("timeline", False)])
def test_read_committed_pull_and_a_row_changed_behind_its_scan(db: str, writer: TripWriter, strategy: str,
                                                               missed: bool) -> None:
    """The pull scans trips in key order and waits on trip 3, which another writer holds. Meanwhile trip 1,
    already scanned, changes and commits. Then the other writer changes trip 3 again and commits, so trip 3
    ends up with a higher rowversion than trip 1."""
    c = consumer(db, strategy)
    first = writer.write_batch([Trip(1, 1, DAY, 0, "requested"), Trip(2, 1, DAY, 0, "requested"),
                                Trip(3, 1, DAY, 0, "requested")])
    c.pull()

    holder = HandWriter(db)
    holder.complete(3, 100)
    t = threading.Thread(target=c.pull)
    t.start()
    wait_until_blocked_or_done(db, holder.spid, t)

    behind = HandWriter(db)
    behind.complete(1, 1100)
    behind_commit = behind.commit()
    holder.complete(3, 3300)
    holder.commit()
    t.join()
    c.pull()
    c.pull()

    assert mirror(db, c)[1] == ((0, "requested", first) if missed else (1100, "completed", behind_commit))
    c.close()


@pytest.mark.parametrize("strategy, missed", [("naive", True), ("minactive", False), ("timeline", False)])
def test_snapshot_pull_and_a_commit_that_finishes_after_a_later_one(db: str, strategy: str, missed: bool) -> None:
    """The slow writer starts first and commits last. Under SNAPSHOT the pull doesn't wait for it."""
    c = consumer(db, strategy, "SNAPSHOT")
    slow = HandWriter(db)
    slow.insert(10)
    fast = HandWriter(db)
    fast.insert(20)
    fast.commit()

    first = {ch.trip_id for ch in c.pull()}
    slow_commit = slow.commit()
    second = {ch.trip_id for ch in c.pull()}

    if missed:
        assert (first, second) == ({20}, set())
        assert 10 not in mirror(db, c)
    else:
        assert (first, second) == (set(), {10, 20})
        assert mirror(db, c)[10][2] == slow_commit
    c.close()


@pytest.mark.parametrize("strategy, torn", [("minactive", True), ("timeline", False)])
def test_commit_split_across_pulls(db: str, writer: TripWriter, strategy: str, torn: bool) -> None:
    """Commit X changes trip 1, another writer starts, commit X changes trip 2 and commits, then the other
    writer commits."""
    c = consumer(db, strategy, "SNAPSHOT")
    writer.write_batch([Trip(1, 1, DAY, 0, "requested"), Trip(2, 1, DAY, 0, "requested")])
    c.pull()

    x = HandWriter(db)
    x.complete(1, 100)
    other = HandWriter(db)
    other.insert(3)
    x.complete(2, 200)
    commit_x = x.commit()

    first = {ch.trip_id for ch in c.pull() if ch.commit_id == commit_x}
    other.commit()
    second = {ch.trip_id for ch in c.pull() if ch.commit_id == commit_x}

    assert (first, second) == (({1}, {2}) if torn else (set(), {1, 2}))
    c.close()


def test_full_run_under_load_keeps_the_shipped_consumer_exact(db: str) -> None:
    report = run_load(db, writers=4, seconds=4, log=lambda _: None)

    assert report.counts.get("commits", 0) > 0 and report.counts.get("rolled_back", 0) > 0
    assert report.error_samples == []
    assert report.source_lost_or_wrong == 0
    assert [c.name for c in report.consumers if c.name == "timeline-rc" and not c.clean] == []
    assert all(c.phantom == 0 for c in report.consumers)
    assert report.ok
