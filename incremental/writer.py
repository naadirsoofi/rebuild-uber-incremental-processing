"""Batch upserts into the source dataset, one commit per batch."""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import date
from typing import Callable

from incremental.db import connect, with_deadlock_retry


@dataclass(frozen=True)
class Trip:
    id: int
    city: int
    date: date
    fare: int
    status: str
    deleted: bool = False


class TripWriter:
    """One writer's connection. Each write_batch call is one transaction and one commit on the timeline."""

    def __init__(self, database: str, writer_id: int, on_retry: Callable[[], None] = lambda: None) -> None:
        self.writer_id = writer_id
        self.on_retry = on_retry
        self.conn = connect(database)

    def write_batch(self, trips: list[Trip], commit: bool = True) -> int | None:
        """Upsert the trips as one commit and return its CommitId. With commit=False the batch fails
        after writing and is rolled back, and nothing is returned."""
        def attempt() -> int | None:
            commit_id = self.begin_batch(trips)
            if commit:
                self.conn.commit()
                return commit_id
            self.conn.rollback()
            return None

        return with_deadlock_retry(self.conn, attempt, self.on_retry)

    def begin_batch(self, trips: list[Trip]) -> int:
        """Write a batch and leave its transaction open. The caller commits or rolls back on self.conn."""
        payload = json.dumps([{**asdict(t), "date": t.date.isoformat()} for t in trips])
        return int(self.conn.cursor().execute(
            "EXEC dbo.WriteBatch @WriterId = ?, @RowsJson = ?", self.writer_id, payload
        ).fetchval())

    def close(self) -> None:
        self.conn.close()
