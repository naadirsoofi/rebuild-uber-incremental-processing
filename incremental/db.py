"""Connections, database setup and deadlock retries."""
from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Callable, TypeVar

import pyodbc

# Dropping and recreating databases leaves pooled connections pointing at nothing.
pyodbc.pooling = False

DEFAULT_SERVER_CONN = (
    "DRIVER={ODBC Driver 18 for SQL Server};SERVER=localhost;"
    "Trusted_Connection=yes;TrustServerCertificate=yes"
)
SCHEMA_PATH = Path(__file__).resolve().parent.parent / "sql" / "schema.sql"
SCRIPT_DATABASE = "RebuildIncrementalProcessing"
MAX_ATTEMPTS = 5
DEADLOCK_SQLSTATE = "40001"

T = TypeVar("T")


def server_conn_str() -> str:
    """ODBC connection string for the server, without a database. Override with REBUILD_SQL_CONN."""
    return os.environ.get("REBUILD_SQL_CONN", DEFAULT_SERVER_CONN)


def connect(database: str, autocommit: bool = False) -> pyodbc.Connection:
    return pyodbc.connect(f"{server_conn_str()};DATABASE={database}", autocommit=autocommit)


def create_database(database: str) -> None:
    """Drop and recreate the database, then run sql/schema.sql against it."""
    if not re.fullmatch(r"[A-Za-z0-9_]+", database):
        raise ValueError(f"Unsafe database name: {database!r}")

    script = SCHEMA_PATH.read_text(encoding="utf-8").replace(f"[{SCRIPT_DATABASE}]", f"[{database}]")
    conn = pyodbc.connect(server_conn_str(), autocommit=True)
    try:
        cur = conn.cursor()
        cur.execute(
            f"IF DB_ID(N'{database}') IS NOT NULL "
            f"BEGIN ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; "
            f"DROP DATABASE [{database}]; END"
        )
        cur.execute(f"CREATE DATABASE [{database}]")
        for batch in re.split(r"^\s*GO\s*$", script, flags=re.MULTILINE | re.IGNORECASE):
            if batch.strip():
                cur.execute(batch)
    finally:
        conn.close()


def with_deadlock_retry(conn: pyodbc.Connection, attempt: Callable[[], T], on_retry: Callable[[], None]) -> T:
    """Run one transaction, rolling back and running it again if SQL Server picks it as a deadlock victim."""
    for tries in range(1, MAX_ATTEMPTS + 1):
        try:
            return attempt()
        except pyodbc.Error as exc:
            conn.rollback()
            if exc.args[0] != DEADLOCK_SQLSTATE or tries == MAX_ATTEMPTS:
                raise
            on_retry()
    raise AssertionError("unreachable")
