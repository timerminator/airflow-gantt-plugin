"""Gantt chart plugin for Apache Airflow 2.10.x — one package, one plugin.

Pages: /gantt/ (day run feed), /gantt/run/ (task Gantt of a run),
/gantt/task/ (SQL query Gantt of a task), /gantt/query/ (Impala execution
graph from the iquery table).

Public API for DAGs and scripts::

    from gantt_plugin import record_sql          # SQL timing recorder
    from gantt_plugin import SQL_LOG_PREFIX, task_log_path, parse_sql_log

Airflow 2.10 discovers plugin files by stem, so this package is excluded from
that scan via ``plugins/.airflowignore`` and registered through the thin
``plugins/gantt_plugin_entry.py`` shim, which imports ``GanttPlugin`` from here.
"""

from __future__ import annotations

from .core import *  # noqa: F401,F403 - public plugin API (models, builders, blueprint, GanttPlugin)
from .core import _make_bar, _state, _visible_interval  # noqa: F401 - helpers covered by unit tests
from .recorder import SQL_LOG_PREFIX, SqlRecorder, record_sql  # noqa: F401

__all__ = ["GanttPlugin", "SQL_LOG_PREFIX", "SqlRecorder", "record_sql"]
