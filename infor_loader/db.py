from __future__ import annotations

import datetime as dt
import math
import sys
import time
from typing import Any, Iterable, Iterator

import pandas as pd

from .config import DEFAULT_DRIVER, TableRef, bracket_identifier

# Login timeout per attempt (the ODBC driver default is 15s).
LOGIN_TIMEOUT_SECONDS = 30
# Pause before each retry of a transient connect failure; len + 1 attempts in all.
CONNECT_RETRY_DELAYS_SECONDS = (10, 30, 60)
# SQLSTATEs that mean "the server did not answer in time", not "you may not log in":
# 08001 unable to connect / login timeout, 08S01 link failure, HYT00/HYT01 timeouts.
# On 2026-10-14 YNBBSTVWP02\PROCDATASRVPROD stalled new logins for ~75s right after
# usp_RunPLM_Batch finished (08001, TCP Provider: Timeout error [258]); with no retry
# that one stall lost PLM's ETLHealth row and failed Preprocessor and report_to_team_etl.
# Bad credentials (28000) raise InterfaceError and are never retried.
_TRANSIENT_SQLSTATES = frozenset({"08001", "08S01", "HYT00", "HYT01"})

# TRUNCATE needs a schema-modification (Sch-M) lock. It waits for every query already
# using the table, and while it waits every new query on that table queues behind it,
# so one TRUNCATE stuck behind a long reader makes the table unreadable for everyone.
# On 2026-12-10 the loads of infor.MDM_ITEM and infor.MDM_VENDOR sat like that for
# ~40 min (10:14 -> 10:55). Four attempts of 20s with 10s pauses: gives up after ~110s.
TRUNCATE_LOCK_WAIT_SECONDS = 20
TRUNCATE_RETRY_PAUSE_SECONDS = 10
TRUNCATE_LOCK_BUDGET_SECONDS = 120
# SQL Server message 1222, "Lock request time out period exceeded.", as pyodbc words it.
_LOCK_TIMEOUT_MESSAGE_NUMBER = "(1222)"


def _is_transient_connect_error(exc: Exception) -> bool:
    import pyodbc

    if not isinstance(exc, pyodbc.OperationalError):
        return False
    sqlstate = exc.args[0] if exc.args else None
    return isinstance(sqlstate, str) and sqlstate in _TRANSIENT_SQLSTATES


def connect_sql_server(server: str, database: str, *, driver: str = DEFAULT_DRIVER):
    """Open a trusted pyodbc connection, retrying transient login timeouts.

    Retries print a WARNING to stderr, which ``capture_streams`` copies into the
    run's log file, so a recovered stall still leaves a trace.
    """
    import pyodbc

    attempts = len(CONNECT_RETRY_DELAYS_SECONDS) + 1
    for attempt in range(1, attempts + 1):
        try:
            return pyodbc.connect(
                driver="{" + driver + "}",
                server=server,
                database=database,
                trusted_connection="yes",
                timeout=LOGIN_TIMEOUT_SECONDS,
            )
        except pyodbc.Error as exc:
            if attempt == attempts or not _is_transient_connect_error(exc):
                raise
            delay = CONNECT_RETRY_DELAYS_SECONDS[attempt - 1]
            print(
                f"WARNING: connect to {server}/{database} failed on attempt {attempt}/{attempts} "
                f"({exc.args[0]}); retrying in {delay}s.",
                file=sys.stderr,
            )
            time.sleep(delay)
    raise AssertionError("unreachable")


def create_sqlalchemy_engine(server: str, database: str, *, driver: str = DEFAULT_DRIVER):
    from sqlalchemy import create_engine

    # Pooled connections come from connect_sql_server so they share its retry.
    return create_engine(
        "mssql+pyodbc://",
        creator=lambda: connect_sql_server(server, database, driver=driver),
    )


def get_table_columns(cnxn: Any, table: TableRef) -> list[dict[str, Any]]:
    sql = """
        SELECT
            COLUMN_NAME,
            DATA_TYPE,
            CHARACTER_MAXIMUM_LENGTH,
            NUMERIC_PRECISION,
            NUMERIC_SCALE,
            IS_NULLABLE,
            COLUMNPROPERTY(
                OBJECT_ID(QUOTENAME(TABLE_SCHEMA) + '.' + QUOTENAME(TABLE_NAME)),
                COLUMN_NAME,
                'IsIdentity'
            ) AS IS_IDENTITY,
            ORDINAL_POSITION
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
        ORDER BY ORDINAL_POSITION
    """
    cursor = cnxn.cursor()
    rows = cursor.execute(sql, table.schema, table.table).fetchall()
    if rows:
        return [
            {
                "name": row.COLUMN_NAME,
                "data_type": row.DATA_TYPE,
                "max_length": row.CHARACTER_MAXIMUM_LENGTH,
                "numeric_precision": row.NUMERIC_PRECISION,
                "numeric_scale": row.NUMERIC_SCALE,
                "is_nullable": row.IS_NULLABLE,
                "is_identity": bool(row.IS_IDENTITY),
                "ordinal_position": row.ORDINAL_POSITION,
            }
            for row in rows
        ]

    # Fallback for unusual schemas/table names where INFORMATION_SCHEMA is blocked.
    cursor.execute(f"SELECT TOP 0 * FROM {table.qualified_name()}")
    return [
        {
            "name": column[0],
            "data_type": None,
            "max_length": None,
            "numeric_precision": None,
            "numeric_scale": None,
            "is_nullable": None,
            "is_identity": False,
            "ordinal_position": index + 1,
        }
        for index, column in enumerate(cursor.description or [])
    ]


def get_insert_columns(cnxn: Any, table: TableRef, *, skip_identity_columns: bool = False) -> list[str]:
    columns = get_table_columns(cnxn, table)
    if skip_identity_columns:
        columns = [column for column in columns if not column.get("is_identity")]
    return [column["name"] for column in columns]


class TruncateLockTimeout(RuntimeError):
    """TRUNCATE could not get its table lock in time; the table was left unchanged."""


def _is_lock_timeout(exc: Exception) -> bool:
    import pyodbc

    return isinstance(exc, pyodbc.Error) and any(
        _LOCK_TIMEOUT_MESSAGE_NUMBER in str(arg) for arg in exc.args
    )


def truncate_table(cnxn: Any, table: TableRef) -> None:
    """TRUNCATE ``table`` and commit, giving up if its lock is not free within ~2 minutes.

    Each attempt waits at most TRUNCATE_LOCK_WAIT_SECONDS for the lock, then steps
    aside for TRUNCATE_RETRY_PAUSE_SECONDS so the queries queued behind it get
    through. Raises TruncateLockTimeout, with the table untouched, once the budget is
    spent. Retries print a WARNING to stderr, which ``capture_streams`` copies into
    the run's log file, as connect_sql_server's retries do.
    """
    statement = f"TRUNCATE TABLE {table.qualified_name()}"
    started = time.monotonic()
    deadline = started + TRUNCATE_LOCK_BUDGET_SECONDS
    cursor = cnxn.cursor()
    try:
        cursor.execute(f"SET LOCK_TIMEOUT {TRUNCATE_LOCK_WAIT_SECONDS * 1000}")
        attempt = 0
        while True:
            attempt += 1
            try:
                cursor.execute(statement)
                cnxn.commit()
                return
            except Exception as exc:
                if not _is_lock_timeout(exc):
                    raise
                # A lock timeout aborts only the statement and leaves the implicit
                # transaction open. Every caller commits its writes before calling
                # here, so rolling back discards nothing but the failed attempt.
                cnxn.rollback()
                if (
                    time.monotonic() + TRUNCATE_RETRY_PAUSE_SECONDS + TRUNCATE_LOCK_WAIT_SECONDS
                    > deadline
                ):
                    raise TruncateLockTimeout(
                        f"TRUNCATE of {table.display_name(include_server=True)} could not get "
                        f"its table lock in {attempt} attempt(s) over "
                        f"{time.monotonic() - started:.0f}s: another "
                        f"session is using the table. The table was left unchanged; rerun "
                        f"this load once that session has finished."
                    ) from exc
                print(
                    f"WARNING: TRUNCATE of {table.display_name(include_server=True)} waited "
                    f"{TRUNCATE_LOCK_WAIT_SECONDS}s for its lock on attempt {attempt} "
                    f"(another session is using the table); retrying in "
                    f"{TRUNCATE_RETRY_PAUSE_SECONDS}s.",
                    file=sys.stderr,
                )
                time.sleep(TRUNCATE_RETRY_PAUSE_SECONDS)
    finally:
        # Back to the server default (wait indefinitely) so the insert that follows on
        # this connection behaves as it always has. Best effort: if the connection is
        # broken, the error that got us here is the one worth raising.
        try:
            cursor.execute("SET LOCK_TIMEOUT -1")
        except Exception:
            pass
        cursor.close()


def get_max_value(cnxn: Any, table: TableRef, column: str) -> Any:
    """Return ``MAX(column)`` from ``table``, or None when the table has no rows
    (or the column is all-NULL). Used by the delta-overlap validation."""
    cursor = cnxn.cursor()
    sql = f"SELECT MAX({bracket_identifier(column)}) FROM {table.qualified_name()}"
    row = cursor.execute(sql).fetchone()
    cursor.close()
    return row[0] if row is not None else None


def count_rows(cnxn: Any, table: TableRef) -> int:
    cursor = cnxn.cursor()
    count = cursor.execute(f"SELECT COUNT(*) FROM {table.qualified_name()}").fetchone()[0]
    cursor.close()
    return int(count)


def read_table(
    table: TableRef,
    columns: list[str] | None = None,
    *,
    driver: str = DEFAULT_DRIVER,
) -> pd.DataFrame:
    """Read a SQL Server table into a DataFrame, selecting ``columns`` if given."""
    engine = create_sqlalchemy_engine(table.server, table.database, driver=driver)
    try:
        column_sql = ",".join(bracket_identifier(column) for column in columns) if columns else "*"
        return pd.read_sql_query(f"SELECT {column_sql} FROM {table.qualified_name()}", engine)
    finally:
        engine.dispose()


def read_table_chunks(
    table: TableRef,
    columns: list[str] | None = None,
    *,
    chunk_size: int = 500_000,
    driver: str = DEFAULT_DRIVER,
) -> Iterator[pd.DataFrame]:
    """Stream a SQL Server table as DataFrame chunks of up to ``chunk_size`` rows.

    The query executes once; rows are fetched lazily as the iterator is consumed,
    so at most one chunk is held in memory at a time. The engine is disposed when
    the iterator is exhausted or closed.
    """
    engine = create_sqlalchemy_engine(table.server, table.database, driver=driver)
    try:
        column_sql = ",".join(bracket_identifier(column) for column in columns) if columns else "*"
        yield from pd.read_sql_query(
            f"SELECT {column_sql} FROM {table.qualified_name()}", engine, chunksize=chunk_size
        )
    finally:
        engine.dispose()


def execute_statements(cnxn: Any, statements: Iterable[str]) -> None:
    cursor = cnxn.cursor()
    for statement in statements:
        cursor.execute(statement)
    cnxn.commit()


def insert_dataframe(
    cnxn: Any,
    table: TableRef,
    df: pd.DataFrame,
    columns: list[str],
    *,
    batch_size: int = 50_000,
) -> int:
    if not columns:
        raise ValueError(f"No insert columns resolved for {table.display_name()}")

    insert_columns = ",".join(bracket_identifier(column) for column in columns)
    placeholders = ",".join("?" for _ in columns)
    insert_sql = f"INSERT INTO {table.qualified_name()} ({insert_columns}) VALUES ({placeholders})"

    cursor = cnxn.cursor()
    cursor.fast_executemany = True
    row_count = 0
    for start in range(0, len(df), batch_size):
        chunk = df.iloc[start : start + batch_size]
        values = [_clean_row(row) for row in chunk[columns].itertuples(index=False, name=None)]
        if values:
            cursor.executemany(insert_sql, values)
            cnxn.commit()
            row_count += len(values)
    cursor.close()
    return row_count


def insert_health_record(cnxn: Any, table: TableRef, payload: dict[str, Any]) -> None:
    columns = [
        "ProcessName",
        "ProcessID",
        "SourceFilePath",
        "LastRunTime",
        "TargetTableName",
        "TaskStatus",
        "RowCount",
        "PackagePath",
        "LogFilePath",
        "STGTableName",
        "ProcessFrequency",
        "Error",
        "Duration",
        "DBConnection",
        "ProcessType",
        "TargetTableType",
    ]
    insert_columns = ",".join(bracket_identifier(column) for column in columns)
    placeholders = ",".join("?" for _ in columns)
    sql = f"INSERT INTO {table.qualified_name()} ({insert_columns}) VALUES ({placeholders})"
    values = [_clean_value(payload.get(column)) for column in columns]
    cursor = cnxn.cursor()
    cursor.execute(sql, *values)
    cnxn.commit()
    cursor.close()


def _clean_row(row: tuple[Any, ...]) -> tuple[Any, ...]:
    return tuple(_clean_value(value) for value in row)


def _clean_value(value: Any) -> Any:
    if value is None:
        return None
    if value is pd.NaT:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if pd.isna(value) and not isinstance(value, (str, bytes)):
        return None
    if isinstance(value, pd.Timestamp):
        if value is pd.NaT:
            return None
        return value.to_pydatetime()
    if isinstance(value, dt.date) and not isinstance(value, dt.datetime):
        return value
    return value
