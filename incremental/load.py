"""Writers upsert trips in batches while consumers pull incrementally, then everything is reconciled.

Each writer owns its own trips and records every commit it made, so every change a consumer receives
can be checked exactly, and every consumer's end state can be checked against the writers' records.
"""
from __future__ import annotations

import random
import threading
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Callable

from incremental.consumer import ISOLATIONS, STRATEGIES, Change, Consumer, register_consumer
from incremental.db import connect, create_database
from incremental.writer import Trip, TripWriter

TODAY = date(2026, 12, 1)
CITIES = 50
LATE_DAYS = 30
# The consumer this design would ship. The others run alongside for comparison.
SHIPPED_STRATEGY, SHIPPED_ISOLATION = "timeline", "READ COMMITTED"
MAX_DRAIN_PULLS = 50


class Stats:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counts: Counter[str] = Counter()

    def add(self, key: str, n: int = 1) -> None:
        with self._lock:
            self._counts[key] += n

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._counts)


class Pool:
    """Trip ids with O(1) random pick and removal."""

    def __init__(self) -> None:
        self._items: list[int] = []
        self._index: dict[int, int] = {}

    def __bool__(self) -> bool:
        return bool(self._items)

    def add(self, item: int) -> None:
        self._index[item] = len(self._items)
        self._items.append(item)

    def discard(self, item: int) -> None:
        i = self._index.pop(item, None)
        if i is None:
            return
        last = self._items.pop()
        if i < len(self._items):
            self._items[i] = last
            self._index[last] = i

    def choice(self, rng: random.Random) -> int:
        return self._items[rng.randrange(len(self._items))]


class WriterThread(threading.Thread):
    def __init__(self, database: str, writer_id: int, stats: Stats, stop: threading.Event,
                 fail_rate: float, max_batch: int) -> None:
        super().__init__(daemon=True)
        self.database = database
        self.writer_id = writer_id
        self.stats = stats
        self.stop = stop
        self.fail_rate = fail_rate
        self.max_batch = max_batch
        self.rng = random.Random(writer_id)
        self.next_id = writer_id * 10_000_000 + 1
        self.requested, self.completed = Pool(), Pool()
        # Latest committed state of each trip, and every committed version keyed by (trip, commit).
        self.ledger: dict[int, tuple[Trip, int]] = {}
        self.history: dict[tuple[int, int], Trip] = {}
        self.error_samples: list[str] = []

    def run(self) -> None:
        writer = TripWriter(self.database, self.writer_id, lambda: self.stats.add("deadlock_retries"))
        try:
            while not self.stop.is_set():
                try:
                    self._step(writer)
                except Exception as exc:  # noqa: BLE001 - count it, keep the load going
                    self.stats.add("errors")
                    if len(self.error_samples) < 5:
                        self.error_samples.append(f"writer {self.writer_id}: {type(exc).__name__}: {exc}")
        finally:
            writer.close()

    def _step(self, writer: TripWriter) -> None:
        batch = self._make_batch()
        if not batch:
            return
        if self.rng.random() < self.fail_rate:
            writer.write_batch([t for _, t in batch.values()], commit=False)
            self.stats.add("rolled_back")
            return
        commit_id = writer.write_batch([t for _, t in batch.values()])
        self.stats.add("commits")
        for op, trip in batch.values():
            self.ledger[trip.id] = (trip, commit_id)
            self.history[(trip.id, commit_id)] = trip
            self.stats.add(op)
            if op == "inserts":
                self.requested.add(trip.id)
            elif op == "late_arrivals":
                self.completed.add(trip.id)
            elif op == "completions":
                self.requested.discard(trip.id)
                self.completed.add(trip.id)
            elif op == "deletes":
                self.requested.discard(trip.id)
                self.completed.discard(trip.id)

    def _make_batch(self) -> dict[int, tuple[str, Trip]]:
        rng, batch = self.rng, {}
        for _ in range(rng.randint(1, self.max_batch)):
            roll = rng.random()
            if roll < 0.40:
                op, trip = "inserts", Trip(self._new_id(), rng.randint(1, CITIES), TODAY, 0, "requested")
            elif roll < 0.50:
                late_date = TODAY - timedelta(days=rng.randint(1, LATE_DAYS))
                op, trip = "late_arrivals", Trip(self._new_id(), rng.randint(1, CITIES), late_date,
                                                 rng.randint(500, 6000), "completed")
            elif roll < 0.80 and self.requested:
                old = self.ledger[self.requested.choice(rng)][0]
                op, trip = "completions", Trip(old.id, old.city, old.date, rng.randint(500, 6000), "completed")
            elif roll < 0.92 and self.completed:
                old = self.ledger[self.completed.choice(rng)][0]
                op, trip = "adjustments", Trip(old.id, old.city, old.date,
                                               max(0, old.fare + rng.randint(-300, 300)), old.status)
            elif self.completed or self.requested:
                pool = self.completed if self.completed and (rng.random() < 0.5 or not self.requested) else self.requested
                old = self.ledger[pool.choice(rng)][0]
                op, trip = "deletes", Trip(old.id, old.city, old.date, old.fare, old.status, deleted=True)
            else:
                continue
            batch.setdefault(trip.id, (op, trip))
        return batch

    def _new_id(self) -> int:
        self.next_id += 1
        return self.next_id


class ConsumerThread(threading.Thread):
    def __init__(self, database: str, name: str, strategy: str, isolation: str, stats: Stats,
                 stop: threading.Event, pause: float, seed: int) -> None:
        super().__init__(daemon=True)
        self.database = database
        self.name_ = name
        self.strategy = strategy
        self.isolation = isolation
        self.stats = stats
        self.stop = stop
        self.pause = pause
        self.rng = random.Random(seed)
        self.received: list[tuple[int, Change]] = []
        self.pulls = 0
        self.error_samples: list[str] = []

    def run(self) -> None:
        consumer = Consumer(self.database, self.name_, self.isolation, lambda: self.stats.add("deadlock_retries"))
        try:
            while not self.stop.is_set():
                self._pull(consumer)
                time.sleep(self.rng.uniform(0, self.pause))
            # The writers have stopped by now. Pull until there's nothing left.
            for _ in range(MAX_DRAIN_PULLS):
                if not self._pull(consumer):
                    break
        finally:
            consumer.close()

    def _pull(self, consumer: Consumer) -> int:
        try:
            changes = consumer.pull()
        except Exception as exc:  # noqa: BLE001 - count it, keep the load going
            self.stats.add("errors")
            if len(self.error_samples) < 5:
                self.error_samples.append(f"{self.name_}: {type(exc).__name__}: {exc}")
            return 0
        self.pulls += 1
        self.received.extend((self.pulls, c) for c in changes)
        return len(changes)


@dataclass
class ConsumerResult:
    name: str
    strategy: str
    isolation: str
    pulls: int
    changes: int
    missed: int
    phantom: int
    torn: int
    totals_off: int
    groups_recomputed: int

    @property
    def clean(self) -> bool:
        return self.missed == 0 and self.phantom == 0 and self.torn == 0 and self.totals_off == 0


@dataclass
class Report:
    seconds: float = 0.0
    counts: dict[str, int] = field(default_factory=dict)
    trips: int = 0
    groups: int = 0
    source_lost_or_wrong: int = 0
    consumers: list[ConsumerResult] = field(default_factory=list)
    error_samples: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return (
            self.counts.get("errors", 0) == 0
            and self.source_lost_or_wrong == 0
            and all(c.clean for c in self.consumers
                    if c.strategy == SHIPPED_STRATEGY and c.isolation == SHIPPED_ISOLATION)
        )


def run_load(
    database: str,
    writers: int = 8,
    seconds: float = 20.0,
    fail_rate: float = 0.1,
    max_batch: int = 12,
    pause: float = 0.01,
    strategies: tuple[str, ...] = STRATEGIES,
    isolations: tuple[str, ...] = ISOLATIONS,
    log: Callable[[str], None] = print,
) -> Report:
    create_database(database)
    stats, report = Stats(), Report()
    stop_writers, stop_consumers = threading.Event(), threading.Event()

    consumer_threads = []
    for i, (strategy, isolation) in enumerate((s, iso) for s in strategies for iso in isolations):
        name = f"{strategy}-{'snapshot' if isolation == 'SNAPSHOT' else 'rc'}"
        register_consumer(database, name, strategy)
        consumer_threads.append(ConsumerThread(database, name, strategy, isolation, stats, stop_consumers, pause, 1000 + i))
    writer_threads = [WriterThread(database, w, stats, stop_writers, fail_rate, max_batch) for w in range(1, writers + 1)]

    log(f"{writers} writers and {len(consumer_threads)} consumers for {seconds:g} seconds...")
    started = time.perf_counter()
    for t in [*consumer_threads, *writer_threads]:
        t.start()
    try:
        time.sleep(seconds)
    finally:
        stop_writers.set()
        for t in writer_threads:
            t.join()
        stop_consumers.set()
        for t in consumer_threads:
            t.join()
    report.seconds = time.perf_counter() - started

    history: dict[tuple[int, int], Trip] = {}
    ledger: dict[int, tuple[Trip, int]] = {}
    for t in writer_threads:
        history.update(t.history)
        ledger.update(t.ledger)
        report.error_samples.extend(t.error_samples)
    for t in consumer_threads:
        report.error_samples.extend(t.error_samples)
    expected = {trip_id: (trip.city, trip.date, trip.fare, trip.status, commit_id)
                for trip_id, (trip, commit_id) in ledger.items() if not trip.deleted}

    conn = connect(database, autocommit=True)
    try:
        cur = conn.cursor()
        source = {r[0]: (r[1], r[2], r[3], r[4], r[5]) for r in cur.execute(
            "SELECT TripId, CityId, EventDate, FareCents, Status, LastCommitId FROM dbo.Trips WHERE IsDeleted = 0")}
        report.trips = len(source)
        report.source_lost_or_wrong = _differences(expected, source)
        full_totals = {(r[0], r[1]): tuple(r[2:]) for r in cur.execute(
            "SELECT CityId, EventDate, TripCnt, CompletedCnt, FareCents FROM dbo.DailyTotalsFull")}
        report.groups = len(full_totals)

        for t in consumer_threads:
            mirror = {r[0]: (r[1], r[2], r[3], r[4], r[5]) for r in cur.execute(
                "SELECT TripId, CityId, EventDate, FareCents, Status, LastCommitId FROM dbo.Mirror "
                "WHERE ConsumerName = ?", t.name_)}
            totals = {(r[0], r[1]): tuple(r[2:]) for r in cur.execute(
                "SELECT CityId, EventDate, TripCnt, CompletedCnt, FareCents FROM dbo.DailyTotals "
                "WHERE ConsumerName = ?", t.name_)}
            groups_recomputed = cur.execute(
                "SELECT GroupsRecomputed FROM dbo.Consumers WHERE ConsumerName = ?", t.name_).fetchval()

            pulls_per_commit: defaultdict[int, set[int]] = defaultdict(set)
            phantom = 0
            for pull_no, c in t.received:
                pulls_per_commit[c.commit_id].add(pull_no)
                if history.get((c.trip_id, c.commit_id)) != Trip(c.trip_id, c.city, c.date, c.fare, c.status, c.deleted):
                    phantom += 1

            report.consumers.append(ConsumerResult(
                name=t.name_,
                strategy=t.strategy,
                isolation=t.isolation,
                pulls=t.pulls,
                changes=len(t.received),
                missed=_differences(expected, mirror),
                phantom=phantom,
                torn=sum(1 for pulls in pulls_per_commit.values() if len(pulls) > 1),
                totals_off=_differences(full_totals, totals),
                groups_recomputed=groups_recomputed,
            ))
    finally:
        conn.close()

    report.counts = stats.snapshot()
    return report


def _differences(expected: dict, actual: dict) -> int:
    return sum(1 for k in expected.keys() | actual.keys() if expected.get(k) != actual.get(k))
