"""Registration shim for the gantt_plugin package.

Airflow 2.10 loads plugin files as top-level modules by file stem, which is
incompatible with a package using relative imports. The package itself is
excluded from that scan by ``.airflowignore``; this shim imports it normally
and exposes the single AirflowPlugin subclass for registration.
"""

from gantt_plugin import GanttPlugin

__all__ = ["GanttPlugin"]
