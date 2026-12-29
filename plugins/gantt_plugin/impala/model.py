"""Data model for parsed Apache Impala query profiles.

Everything here is a plain dataclass so it can be inspected in tests and
serialised to JSON for the browser UI.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class ExecStat:
    """One row of the ``ExecSummary`` table."""

    raw_key: str
    fragment: str | None
    op_id: str | None
    name: str
    hosts: int | None = None
    instances: int | None = None
    avg_time: str = ""
    max_time: str = ""
    rows: str = ""
    est_rows: str = ""
    peak_mem: str = ""
    est_peak_mem: str = ""
    detail: str = ""
    avg_seconds: float | None = None
    max_seconds: float | None = None
    rows_value: float | None = None
    est_rows_value: float | None = None
    peak_mem_bytes: float | None = None
    est_peak_mem_bytes: float | None = None
    depth: int = 0

    @property
    def key(self) -> str:
        return self.raw_key


@dataclass
class InstanceRecord:
    """Runtime counters of one fragment instance.

    ``nodes`` maps an operator id (``"3"``), or ``"sender"`` for the data
    stream sender, to the counters printed for that node in the instance
    profile (``RowsReturned``, ``TotalTime``, ``PeakMemoryUsage``, ...).
    """

    fragment: str
    instance_id: str
    host: str = ""
    nodes: dict[str, dict[str, str]] = field(default_factory=dict)


@dataclass
class PlanNode:
    """A node of the distributed plan tree (operator or fragment marker)."""

    key: str
    kind: str  # fragment | operator | join_build | sink | other
    name: str
    op_id: str | None = None
    variant: str = ""
    fragment: str | None = None
    fragment_partitioning: str | None = None
    hosts: int | None = None
    instances: int | None = None
    raw_line: str = ""
    detail_lines: list[str] = field(default_factory=list)
    depth: int = 0
    children: list["PlanNode"] = field(default_factory=list)
    parent: "PlanNode | None" = field(default=None, repr=False)
    stat: ExecStat | None = None


@dataclass
class TimelinePhase:
    """A row of ``Query Compilation`` or ``Query Timeline``."""

    label: str
    elapsed: str = ""
    duration: str = ""
    elapsed_seconds: float | None = None
    duration_seconds: float | None = None
    depth: int = 0


@dataclass
class QueryProfile:
    id: str
    summary: dict[str, str] = field(default_factory=dict)
    plan_header_lines: list[str] = field(default_factory=list)
    plan_root: PlanNode | None = None
    plan_nodes: list[PlanNode] = field(default_factory=list)
    exec_stats: list[ExecStat] = field(default_factory=list)
    exec_summary_lines: list[str] = field(default_factory=list)
    errors: str = ""
    compilation_heading: str = ""
    compilation: list[TimelinePhase] = field(default_factory=list)
    timeline_heading: str = ""
    timeline: list[TimelinePhase] = field(default_factory=list)
    fragment_instances: dict[str, list[InstanceRecord]] = field(default_factory=dict)
    raw: str = ""

    # -- convenience accessors -------------------------------------------------
    @property
    def state(self) -> str:
        return self.summary.get("Query State") or self.summary.get("Impala Query State") or "UNKNOWN"

    @property
    def sql(self) -> str:
        return self.summary.get("Sql Statement", "")

    @property
    def duration(self) -> str:
        return self.summary.get("Duration", "")

    @property
    def fragment_ids(self) -> list[str]:
        seen: list[str] = []
        for node in self.plan_nodes:
            if node.kind == "fragment" and node.fragment and node.fragment not in seen:
                seen.append(node.fragment)
        return seen


@dataclass
class ProfileDocument:
    source_name: str
    queries: list[QueryProfile] = field(default_factory=list)
    text: str = ""
