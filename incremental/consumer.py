"""Downstream consumers that pull only what changed since their last pull."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Callable

from incremental.db import connect, with_deadlock_retry

STRATEGIES = ("naive", "minactive", "timeline")
ISOLATIONS = ("READ COMMITTED", "SNAPSHOT")


@dataclass(frozen=True)
class Change:
    trip_id: int
    city: int
    date: date
    fare: int
    status: str
    deleted: bool
    commit_id: int


def register_consumer(database: str, name: str, strategy: str) -> None:
    if strategy not in STRATEGIES:
        raise ValueError(f"Unknown strategy: {strategy!r}")
    conn = connect(database, autocommit=True)
    try:
        conn.cursor().execute("INSERT dbo.Consumers (ConsumerName, Strategy) VALUES (?, ?)", name, strategy)
    finally:
        conn.close()


class Consumer:
    """One consumer's connection. Each pull reads its changes and applies them downstream in one transaction."""

    def __init__(self, database: str, name: str, isolation: str = "READ COMMITTED",
                 on_retry: Callable[[], None] = lambda: None) -> None:
        if isolation not in ISOLATIONS:
            raise ValueError(f"Unknown isolation level: {isolation!r}")
        self.name = name
        self.on_retry = on_retry
        self.conn = connect(database)
        self.conn.cursor().execute(f"SET TRANSACTION ISOLATION LEVEL {isolation}")
        self.conn.commit()

    def pull(self) -> list[Change]:
        def attempt() -> list[Change]:
            rows = self.conn.cursor().execute("EXEC dbo.PullChanges @ConsumerName = ?", self.name).fetchall()
            self.conn.commit()
            return [Change(r.TripId, r.CityId, r.EventDate, r.FareCents, r.Status, bool(r.IsDeleted), r.LastCommitId)
                    for r in rows]

        return with_deadlock_retry(self.conn, attempt, self.on_retry)

    def close(self) -> None:
        self.conn.close()
