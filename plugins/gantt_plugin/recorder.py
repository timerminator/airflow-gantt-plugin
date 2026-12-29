"""Recorder of SQL query timings for the Gantt plugin's task SQL page.

A task wraps its query execution in ``record_sql()``; every executed query
emits one ``GANTT_SQL {json}`` marker line to stdout, which Airflow captures
into the task log. The plugin's ``/gantt/task/`` page parses these markers
and draws a Gantt chart of the queries inside the task window.

Usage in a DAG (the plugins folder is on sys.path)::

    from gantt_plugin import record_sql

    def _run_queries(**context):
        conn = engine.raw_connection()
        try:
            with record_sql() as rec:
                rec.execute(conn, "SELECT count(*) FROM dag_run")
            conn.commit()
        finally:
            conn.close()

Marker payload: sql, start/end (ISO UTC), state (success/failed), rows
(cursor rowcount), error (exception text for failed queries), queryid
(optional Impala query id; when present the SQL page links to the execution
graph built from the profile stored in the ``iquery`` table).
"""

from __future__ import annotations

import json
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any

SQL_LOG_PREFIX = "GANTT_SQL "


class SqlRecorder:
    """Executes DBAPI queries and prints one GANTT_SQL marker per query."""

    def execute(self, conn: Any, sql: str, params: Any = None, queryid: str | None = None) -> int | None:
        start = datetime.now(timezone.utc)
        cursor = conn.cursor()
        state = "success"
        error = ""
        rows: int | None = None
        try:
            if params is None:
                cursor.execute(sql)
            else:
                cursor.execute(sql, params)
            rows = cursor.rowcount
        except Exception as exc:
            state = "failed"
            error = f"{type(exc).__name__}: {exc}"
            raise
        finally:
            end = datetime.now(timezone.utc)
            payload = {
                "sql": sql,
                "start": start.isoformat(),
                "end": end.isoformat(),
                "state": state,
                "rows": rows,
                "error": error,
                "queryid": queryid or "",
            }
            print(SQL_LOG_PREFIX + json.dumps(payload, ensure_ascii=False), flush=True)
            cursor.close()
        return rows


@contextmanager
def record_sql():
    """Context manager yielding a SqlRecorder for the current task."""
    yield SqlRecorder()
