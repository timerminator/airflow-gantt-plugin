"""Turn parsed Impala profiles into an analysis-friendly graph payload.

The payload is plain JSON-serialisable data consumed by the interactive
HTML viewer (``render.py``) and handy on its own via ``--json``.
"""

from __future__ import annotations

from .model import (
    ExecStat,
    InstanceRecord,
    PlanNode,
    ProfileDocument,
    QueryProfile,
    TimelinePhase,
)
from .parser import (
    normalize_op_id,
    parse_bytes,
    parse_count,
    parse_duration,
)

# ---------------------------------------------------------------------------
# Operator classification and formatting
# ---------------------------------------------------------------------------

CATEGORY_BY_NAME = [
    ("join", ("JOIN",)),
    ("scan", ("SCAN",)),
    ("aggregate", ("AGGREGATE", "AGGREGATION")),
    ("exchange", ("EXCHANGE",)),
    ("sort", ("TOP-N", "SORT")),
    ("analytic", ("ANALYTIC",)),
    ("union", ("UNION",)),
    ("filter", ("FILTER", "SELECT")),
]


def classify_node(node: PlanNode) -> str:
    if node.kind == "fragment":
        return "fragment"
    if node.kind == "join_build":
        return "join"
    if node.kind == "sink":
        return "sink"
    name = node.name.upper()
    for category, needles in CATEGORY_BY_NAME:
        if any(needle in name for needle in needles):
            return category
    return "other"


def fmt_seconds(seconds: float | None) -> str:
    if seconds is None:
        return ""
    if seconds < 1e-6:
        return f"{seconds * 1e9:.0f} ns"
    if seconds < 1e-3:
        return f"{seconds * 1e6:.2f} µs"
    if seconds < 1:
        return f"{seconds * 1e3:.2f} ms"
    return f"{seconds:.2f} s"


def fmt_count(value: float | None) -> str:
    if value is None:
        return ""
    for suffix, factor in (("B", 1e9), ("M", 1e6), ("K", 1e3)):
        if abs(value) >= factor:
            return f"{value / factor:.2f}{suffix}"
    return f"{value:.0f}"


def fmt_bytes(value: float | None) -> str:
    if value is None:
        return ""
    for suffix, factor in (("GB", 1024**3), ("MB", 1024**2), ("KB", 1024)):
        if abs(value) >= factor:
            return f"{value / factor:.2f} {suffix}"
    return f"{value:.0f} B"


def _truncate(text: str, limit: int) -> str:
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


# ---------------------------------------------------------------------------
# Per-instance runtime counters (from "Fragment Fxx / Instance ..." sections)
# ---------------------------------------------------------------------------


def _instance_entries(
    records: list[InstanceRecord], node_key: str, fallback_key: str | None = None
) -> list[dict]:
    entries: list[dict] = []
    for record in records:
        counters = record.nodes.get(node_key)
        if not counters and fallback_key:
            counters = record.nodes.get(fallback_key)
        if not counters:
            continue
        # Merge fragment-wide counters under per-node ones when both exist.
        merged = dict(record.nodes.get(fallback_key, {})) if fallback_key else {}
        merged.update(counters)
        counters = merged
        time_raw = counters.get("TotalTime", "")
        rows_raw = counters.get("RowsReturned") or counters.get("RowsSent") or counters.get("RowsProduced") or ""
        peak_raw = counters.get("PeakMemoryUsage", "")
        sent_raw = counters.get("TotalBytesSent", "")
        read_raw = counters.get("BytesRead", "")
        entries.append(
            {
                "instance": record.instance_id,
                "host": record.host,
                "time": time_raw,
                "timeSeconds": parse_duration(time_raw),
                "rows": rows_raw,
                "rowsValue": parse_count(rows_raw),
                "peakMem": peak_raw,
                "peakMemBytes": parse_bytes(peak_raw),
                "bytesSentRaw": sent_raw,
                "bytesSentBytes": parse_bytes(sent_raw),
                "bytesReadRaw": read_raw,
                "bytesReadBytes": parse_bytes(read_raw),
                "spilledPartitions": parse_count(counters.get("SpilledPartitions")) or 0.0,
                "spilledBytes": parse_bytes(counters.get("SpilledBytes")) or 0.0,
            }
        )
    return entries


def summarize_instances(
    records: list[InstanceRecord], node_key: str, fallback_key: str | None = None
) -> dict | None:
    """Aggregate the runtime counters of one operator across all its instances."""
    entries = _instance_entries(records, node_key, fallback_key)
    if not entries:
        return None

    times = [e["timeSeconds"] for e in entries if e["timeSeconds"] is not None]
    rows = [e["rowsValue"] for e in entries if e["rowsValue"] is not None]
    memory = [e["peakMemBytes"] for e in entries if e["peakMemBytes"] is not None]
    slowest = sorted(entries, key=lambda e: e["timeSeconds"] or 0.0, reverse=True)[:5]

    return {
        "count": len(entries),
        "hosts": sorted({e["host"] for e in entries if e["host"]}),
        "timeAvgSeconds": sum(times) / len(times) if times else None,
        "timeMaxSeconds": max(times) if times else None,
        "timeMinSeconds": min(times) if times else None,
        "rowsSum": sum(rows) if rows else None,
        "rowsMax": max(rows) if rows else None,
        "peakMemMaxBytes": max(memory) if memory else None,
        "spilledPartitions": sum(e["spilledPartitions"] for e in entries),
        "spilledBytes": sum(e["spilledBytes"] for e in entries),
        "bytesSentSum": sum(e["bytesSentBytes"] or 0.0 for e in entries),
        "bytesReadSum": sum(e["bytesReadBytes"] or 0.0 for e in entries),
        "slowest": [
            {
                "instance": e["instance"],
                "host": e["host"],
                "time": e["time"],
                "timeSeconds": e["timeSeconds"],
                "rows": e["rows"],
                "peakMem": e["peakMem"],
                "peakMemBytes": e["peakMemBytes"],
            }
            for e in slowest
        ],
    }


# ---------------------------------------------------------------------------
# Graph payload
# ---------------------------------------------------------------------------


def _phase_payload(phases: list[TimelinePhase]) -> list[dict]:
    return [
        {
            "label": phase.label,
            "elapsed": phase.elapsed,
            "duration": phase.duration,
            "elapsedSeconds": phase.elapsed_seconds,
            "durationSeconds": phase.duration_seconds,
            "depth": phase.depth,
        }
        for phase in phases
    ]


def _node_payload(query: QueryProfile, node: PlanNode) -> dict:
    stat: ExecStat | None = node.stat
    category = classify_node(node)
    fragment = node.fragment or (node.key if node.kind == "fragment" else None)
    records = query.fragment_instances.get(fragment or "", [])

    instance_stats: dict | None = None
    if node.kind == "fragment":
        instance_stats = summarize_instances(records, "sender", fallback_key="instance")
    elif node.kind == "operator" and node.op_id:
        instance_stats = summarize_instances(records, normalize_op_id(node.op_id) or "")

    avg_seconds = stat.avg_seconds if stat else None
    max_seconds = stat.max_seconds if stat else None
    rows_value = stat.rows_value if stat else None
    rows_raw = stat.rows if stat else ""
    est_rows_value = stat.est_rows_value if stat else None
    est_rows_raw = stat.est_rows if stat else ""
    peak_bytes = stat.peak_mem_bytes if stat else None
    peak_raw = stat.peak_mem if stat else ""
    est_peak_bytes = stat.est_peak_mem_bytes if stat else None
    est_peak_raw = stat.est_peak_mem if stat else ""

    # Fragments carry no exchange row of their own in the plan; use sender stats.
    if node.kind == "fragment" and instance_stats:
        if rows_value is None and instance_stats["rowsSum"] is not None:
            rows_value = instance_stats["rowsSum"]
            rows_raw = fmt_count(rows_value)
        if peak_bytes is None and instance_stats["peakMemMaxBytes"] is not None:
            peak_bytes = instance_stats["peakMemMaxBytes"]
            peak_raw = fmt_bytes(peak_bytes)
        if avg_seconds is None and instance_stats["timeAvgSeconds"] is not None:
            avg_seconds = instance_stats["timeAvgSeconds"]
        if max_seconds is None and instance_stats["timeMaxSeconds"] is not None:
            max_seconds = instance_stats["timeMaxSeconds"]

    if node.kind == "operator" and not stat and instance_stats:
        if avg_seconds is None:
            avg_seconds = instance_stats["timeAvgSeconds"]
        if max_seconds is None:
            max_seconds = instance_stats["timeMaxSeconds"]
        if rows_value is None and instance_stats["rowsSum"] is not None:
            rows_value = instance_stats["rowsSum"]
            rows_raw = fmt_count(rows_value)

    hosts = node.hosts if node.kind == "fragment" else (stat.hosts if stat else None)
    instances = node.instances if node.kind == "fragment" else (stat.instances if stat else None)
    if instances is None and instance_stats:
        instances = instance_stats["count"]

    detail = (stat.detail if stat else "") or ""
    second_line = ""
    if node.kind == "fragment":
        second_line = node.fragment_partitioning or ""
    elif node.kind == "join_build":
        second_line = "build side"
        detail = detail or "build side"
    elif node.kind == "sink":
        second_line = "fragment root"
        detail = detail or "fragment root"
    else:
        second_line = detail or node.variant

    skew = None
    if avg_seconds and max_seconds and avg_seconds > 0 and (stat.instances or 1) > 1:
        skew = max_seconds / avg_seconds

    row_ratio = None
    if rows_value and est_rows_value and rows_value > 0 and est_rows_value > 0:
        row_ratio = max(rows_value / est_rows_value, est_rows_value / rows_value)

    return {
        "id": node.key,
        "kind": node.kind,
        "category": category,
        "name": node.name,
        "opId": node.op_id,
        "fragment": fragment,
        "variant": node.variant,
        "detail": detail,
        "partitioning": node.fragment_partitioning or "",
        "secondLine": second_line,
        "rawLine": node.raw_line,
        "planLines": node.detail_lines,
        "hosts": hosts,
        "instances": instances,
        "avgTime": stat.avg_time if stat else fmt_seconds(avg_seconds),
        "avgSeconds": avg_seconds,
        "maxTime": stat.max_time if stat else fmt_seconds(max_seconds),
        "maxSeconds": max_seconds,
        "rows": rows_raw,
        "rowsValue": rows_value,
        "estRows": est_rows_raw,
        "estRowsValue": est_rows_value,
        "peakMem": peak_raw,
        "peakMemBytes": peak_bytes,
        "estPeakMem": est_peak_raw,
        "estPeakMemBytes": est_peak_bytes,
        "skew": skew,
        "rowRatio": row_ratio,
        "instanceStats": instance_stats,
        "hasStat": stat is not None,
        "parent": node.parent.key if node.parent else None,
    }


def _edges_payload(nodes: list[dict]) -> list[dict]:
    """Edges point from producer to consumer (data flows towards the root)."""
    by_id = {node["id"]: node for node in nodes}
    edges: list[dict] = []
    for node in nodes:
        parent_id = node.get("parent")
        if not parent_id or parent_id not in by_id:
            continue
        edges.append(
            {
                "from": node["id"],
                "to": parent_id,
                "rows": node["rows"],
                "rowsValue": node["rowsValue"],
                "timeSeconds": node["avgSeconds"],
                "fragment": node["fragment"],
            }
        )
    return edges


def _build_warnings(query: QueryProfile, node_payloads: list[dict]) -> list[dict]:
    warnings: list[dict] = []
    state = query.state
    if state and state not in ("FINISHED", "RUNNING"):
        text = f"Query state is {state}."
        if query.errors:
            text += " " + query.errors.splitlines()[0].strip()[:300]
        warnings.append({"severity": "error", "text": text})
    elif query.errors:
        warnings.append(
            {"severity": "warn", "text": "Profile reports errors: " + query.errors.splitlines()[0].strip()[:300]}
        )

    if not query.exec_stats and query.plan_nodes:
        warnings.append(
            {
                "severity": "info",
                "text": "No ExecSummary table in this profile: runtime metrics (time, rows, memory) are not available.",
            }
        )

    def describe(node: dict) -> str:
        if node["kind"] == "fragment":
            return node["id"]
        op = f"{node['opId']}:{node['name']}" if node["opId"] else node["name"]
        return f"{op} ({node['fragment']})" if node["fragment"] else op

    skews: list[tuple[float, dict]] = []
    estimates: list[tuple[float, dict]] = []
    spills: list[dict] = []

    for node in node_payloads:
        if node["kind"] not in ("operator", "join_build"):
            continue
        skew = node.get("skew")
        if skew and skew >= 2.0 and (node.get("maxSeconds") or 0) >= 0.001:
            skews.append((skew, node))
        ratio = node.get("rowRatio")
        if ratio and ratio >= 10.0:
            estimates.append((ratio, node))
        stats = node.get("instanceStats")
        if stats and (stats.get("spilledPartitions") or 0) > 0:
            spills.append(node)

    for skew, node in sorted(skews, key=lambda item: item[0], reverse=True)[:5]:
        warnings.append(
            {
                "severity": "warn",
                "text": (
                    f"Instance skew in {describe(node)}: slowest instance is {skew:.1f}× the average "
                    f"(max {node['maxTime']}, avg {node['avgTime']} over {node['instances']} instances)."
                ),
            }
        )
    for ratio, node in sorted(estimates, key=lambda item: item[0], reverse=True)[:5]:
        warnings.append(
            {
                "severity": "warn",
                "text": (
                    f"Row estimate off {ratio:.0f}× for {describe(node)}: estimated "
                    f"{node['estRows']} rows, produced {node['rows']}."
                ),
            }
        )
    for node in spills[:5]:
        stats = node["instanceStats"]
        warnings.append(
            {
                "severity": "warn",
                "text": (
                    f"Spill in {describe(node)}: {stats['spilledPartitions']:.0f} spilled partitions"
                    + (f", {fmt_bytes(stats['spilledBytes'])} written" if stats.get("spilledBytes") else "")
                    + "."
                ),
            }
        )
    return warnings


def build_query_payload(query: QueryProfile) -> dict:
    """Build the complete graph/UI payload for one query profile."""
    node_payloads = [_node_payload(query, node) for node in query.plan_nodes]
    edges = _edges_payload(node_payloads)

    max_avg = max((n["avgSeconds"] or 0.0 for n in node_payloads), default=0.0)
    max_rows = max((n["rowsValue"] or 0.0 for n in node_payloads), default=0.0)
    max_peak = max((n["peakMemBytes"] or 0.0 for n in node_payloads), default=0.0)
    for node in node_payloads:
        node["timeShare"] = (node["avgSeconds"] or 0.0) / max_avg if max_avg else 0.0
        node["rowsShare"] = (node["rowsValue"] or 0.0) / max_rows if max_rows else 0.0
        node["memShare"] = (node["peakMemBytes"] or 0.0) / max_peak if max_peak else 0.0

    fragments: list[dict] = []
    for fragment_id in query.fragment_ids:
        fragment_nodes = [
            n for n in node_payloads if n["kind"] == "fragment" and n["id"] == fragment_id
        ]
        if fragment_nodes:
            fragments.append(
                {
                    "id": fragment_id,
                    "partitioning": fragment_nodes[0].get("partitioning") or "",
                    "hosts": fragment_nodes[0].get("hosts"),
                    "instances": fragment_nodes[0].get("instances"),
                    "nodeCount": sum(
                        1
                        for n in node_payloads
                        if n["fragment"] == fragment_id and n["kind"] in ("operator", "join_build", "sink")
                    ),
                }
            )

    duration_seconds = parse_duration(query.duration) or parse_duration(query.timeline_heading)
    warnings = _build_warnings(query, node_payloads)
    summary = dict(query.summary)
    if not summary.get("Duration") and query.timeline_heading:
        # Legacy profiles omit the Duration summary field; the timeline heading has it.
        summary["Duration"] = query.timeline_heading

    return {
        "id": query.id,
        "state": query.state,
        "status": query.summary.get("Query Status", ""),
        "queryType": query.summary.get("Query Type", ""),
        "sql": query.sql,
        "errors": query.errors,
        "summary": summary,
        "duration": summary.get("Duration", "") or query.timeline_heading,
        "durationSeconds": duration_seconds,
        "planHeaderLines": query.plan_header_lines,
        "timeline": _phase_payload(query.timeline),
        "timelineHeading": query.timeline_heading,
        "compilation": _phase_payload(query.compilation),
        "compilationHeading": query.compilation_heading,
        "fragments": fragments,
        "nodes": node_payloads,
        "edges": edges,
        "warnings": warnings,
        "hasExecSummary": bool(query.exec_stats),
        "hasPlan": query.plan_root is not None,
        "stats": {
            "operatorCount": sum(
                1 for n in node_payloads if n["kind"] in ("operator", "join_build")
            ),
            "fragmentCount": len(fragments),
            "maxAvgSeconds": max_avg,
            "maxRowsValue": max_rows,
            "maxPeakMemBytes": max_peak,
        },
    }


def build_document_payload(
    document: ProfileDocument,
    *,
    source_name: str | None = None,
    initial_query: int = 0,
) -> dict:
    """Wrap all queries of a profile/log into one payload for the viewer."""
    queries = [build_query_payload(query) for query in document.queries]
    if not queries:
        queries = [empty_query_payload()]
    initial_query = max(0, min(initial_query, len(queries) - 1))
    return {
        "source": source_name if source_name is not None else document.source_name,
        "generator": "impala-profile-graph",
        "initialQuery": initial_query,
        "queries": queries,
    }


def empty_query_payload() -> dict:
    return {
        "id": "",
        "state": "UNKNOWN",
        "status": "",
        "queryType": "",
        "sql": "",
        "errors": "",
        "summary": {},
        "duration": "",
        "durationSeconds": None,
        "planHeaderLines": [],
        "timeline": [],
        "timelineHeading": "",
        "compilation": [],
        "compilationHeading": "",
        "fragments": [],
        "nodes": [],
        "edges": [],
        "warnings": [
            {"severity": "warn", "text": "No query profile with a Summary / Plan was found in the input."}
        ],
        "hasExecSummary": False,
        "hasPlan": False,
        "stats": {
            "operatorCount": 0,
            "fragmentCount": 0,
            "maxAvgSeconds": 0.0,
            "maxRowsValue": 0.0,
            "maxPeakMemBytes": 0.0,
        },
    }
