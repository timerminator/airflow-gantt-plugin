"""Parse Apache Impala text query profiles.

Supported inputs
----------------
* A single query profile as printed by ``impala-shell`` / the web UI
  (``Query (id=...):`` ... ``Summary:`` ... ``ExecSummary:`` ...).
* A profile *log* with several concatenated query profiles.
* A gzip-compressed profile file.

Compressed binary profile logs (the base64 + Thrift format written by newer
Impala versions) are detected and rejected with an explanatory error, because
they are not text profiles.
"""

from __future__ import annotations

import base64
import binascii
import gzip
import re
import zlib
from pathlib import Path

from .model import (
    ExecStat,
    InstanceRecord,
    PlanNode,
    ProfileDocument,
    QueryProfile,
    TimelinePhase,
)

# ---------------------------------------------------------------------------
# Small value parsers (Impala "pretty" formats)
# ---------------------------------------------------------------------------

_DURATION_TOKEN_RE = re.compile(r"(\d+(?:\.\d+)?)\s*(ns|us|µs|ms|s|m|h)")
_UNIT_SECONDS = {
    "ns": 1e-9,
    "us": 1e-6,
    "µs": 1e-6,
    "ms": 1e-3,
    "s": 1.0,
    "m": 60.0,
    "h": 3600.0,
}

_COUNT_RE = re.compile(r"^([\d,]+(?:\.\d+)?)\s*([KMGTP]?)$")
_COUNT_MULT = {"": 1.0, "K": 1e3, "M": 1e6, "G": 1e9, "T": 1e12, "P": 1e15}

_MEM_RE = re.compile(r"^([\d.]+)\s*(B|KB|MB|GB|TB|PB)?$")
_MEM_MULT = {
    "": 1.0,
    "B": 1.0,
    "KB": 1024.0,
    "MB": 1024.0**2,
    "GB": 1024.0**3,
    "TB": 1024.0**4,
    "PB": 1024.0**5,
}
_EXACT_RE = re.compile(r"\((\d+)\)\s*$")


def parse_duration(text: str | None) -> float | None:
    """``"1s234ms"`` -> ``1.234`` seconds.  Returns ``None`` if unparseable."""
    if not text:
        return None
    # Drop annotations such as "2s615ms (2615745 us)" or "(Number of samples: 3)".
    cleaned = re.sub(r"\([^)]*\)", " ", text)
    matches = _DURATION_TOKEN_RE.findall(cleaned)
    if not matches:
        return None
    total = 0.0
    for number, unit in matches:
        total += float(number) * _UNIT_SECONDS[unit]
    return total


def parse_count(text: str | None) -> float | None:
    """``"18.98K"`` -> ``18980``.  Uses ``(1824)`` exact values when present."""
    if not text:
        return None
    text = text.strip()
    exact = _EXACT_RE.search(text)
    if exact:
        return float(exact.group(1))
    match = _COUNT_RE.match(text)
    if not match:
        return None
    return float(match.group(1).replace(",", "")) * _COUNT_MULT[match.group(2)]


def parse_bytes(text: str | None) -> float | None:
    """``"4.01 MB"`` -> bytes.  Uses ``(4202496)`` exact values when present."""
    if not text:
        return None
    text = text.strip()
    exact = _EXACT_RE.search(text)
    if exact:
        return float(exact.group(1))
    match = _MEM_RE.match(text)
    if not match:
        return None
    return float(match.group(1)) * _MEM_MULT[match.group(2) or ""]


def normalize_op_id(op_id: str | None) -> str | None:
    """``"03"`` -> ``"3"`` so plan, ExecSummary and instance ids line up."""
    if op_id is None:
        return None
    try:
        return str(int(op_id))
    except ValueError:
        return op_id


# ---------------------------------------------------------------------------
# Regexes describing the profile text layout
# ---------------------------------------------------------------------------

_QUERY_HEADER_RE = re.compile(r"^Query \(id=([^)]*)\):\s*$")
_SUMMARY_HEADING_RE = re.compile(r"^ {2}Summary:\s*$")
_SUMMARY_KEY_RE = re.compile(r"^ {4}([A-Z][^:\n]{0,90}):(?:[ ](.*))?$")
_SECTION_RE = re.compile(r"^ {2}[A-Za-z][^:\n]*:\s*$")
_FRAGMENT_SECTION_RE = re.compile(r"^ {4}Fragment (F\d+):\s*$")
_INSTANCE_RE = re.compile(r"^ {6}Instance (\S+) \(host=([^)]*)\):\s*$")
_NODE_BLOCK_RE = re.compile(r"^(\s+)(\w+) \((?:id|dst_id)=(\d+)\):\s*$")
_COUNTER_RE = re.compile(r"^(\s+)- ([A-Za-z0-9_]+):\s*(.*?)\s*$")
_SEPARATOR_RE = re.compile(r"^-{10,}\s*$")
_PREFIX_RE = re.compile(r"^(?:\|--|\|  |   )*")

_FRAGMENT_RE = re.compile(
    r"^(F\d+):PLAN FRAGMENT\s*(?:\[(.*?)\])?\s*(?:hosts=(\d+))?\s*(?:instances=(\d+))?\s*$"
)
_OPERATOR_RE = re.compile(r"^(\d+):([A-Z][A-Z0-9 _/.\-]*?)(?:\s+\[(.*)\])?$")
_GENERIC_NODE_RE = re.compile(r"^([A-Z][A-Z0-9 _/.\-]*?)(?:\s+\[(.*)\])?$")

_EXEC_OP_FRAGMENT_RE = re.compile(r"^(F\d+):([A-Z][A-Z0-9 _\-/]*)$")
_EXEC_OP_OPERATOR_RE = re.compile(r"^(\d+):([A-Z][A-Z0-9 _\-/]*)$")
_TOKEN_RE = re.compile(r"\S+")

_EXEC_COLUMNS = [
    ("hosts", "#Hosts"),
    ("instances", "#Inst"),
    ("avg_time", "Avg Time"),
    ("max_time", "Max Time"),
    ("rows", "#Rows"),
    ("est_rows", "Est. #Rows"),
    ("peak_mem", "Peak Mem"),
    ("est_peak_mem", "Est. Peak Mem"),
    ("detail", "Detail"),
]

_PHASE_RE = re.compile(r"^(\s*)-\s*(.+?):\s*(\S+?)(?:\s*\(([^)]*)\))?\s*$")


# ---------------------------------------------------------------------------
# Public entry points
# ---------------------------------------------------------------------------


def load_profile(path: str | Path) -> ProfileDocument:
    """Read *path* and parse it as an Impala text profile (or profile log)."""
    path = Path(path)
    data = path.read_bytes()
    if data[:2] == b"\x1f\x8b":
        data = gzip.decompress(data)
    text = _decode_text(data)
    if not _looks_like_profile(text):
        decoded = _decode_compressed_log(text)
        if decoded is None:
            raise ValueError(
                f"{path.name} does not look like an Impala text profile: "
                "no 'Query (id=...)' header, plan or ExecSummary was found."
            )
        text = decoded
    return parse_profile_text(text, source_name=path.name)


def parse_profile_text(text: str, source_name: str = "") -> ProfileDocument:
    """Parse one profile or a concatenated profile log."""
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    lines = text.split("\n")

    blocks: list[tuple[str, list[str]]] = []
    current_id: str | None = None
    current_lines: list[str] = []
    for line in lines:
        match = _QUERY_HEADER_RE.match(line)
        if match:
            if current_id is not None:
                blocks.append((current_id, current_lines))
            current_id = match.group(1)
            current_lines = [line]
        elif current_id is not None:
            current_lines.append(line)
    if current_id is not None:
        blocks.append((current_id, current_lines))

    if not blocks:
        blocks = [("", lines)]

    queries = [_parse_query(query_id, block_lines) for query_id, block_lines in blocks]
    return ProfileDocument(source_name=source_name, queries=queries, text=text)


# ---------------------------------------------------------------------------
# Decoding helpers
# ---------------------------------------------------------------------------


def _decode_text(data: bytes) -> str:
    for encoding in ("utf-8-sig", "utf-8", "cp1252"):
        try:
            return data.decode(encoding).replace("\r\n", "\n").replace("\r", "\n")
        except UnicodeDecodeError:
            continue
    return data.decode("utf-8", errors="replace").replace("\r\n", "\n").replace("\r", "\n")


def _looks_like_profile(text: str) -> bool:
    return any(
        marker in text
        for marker in ("Query (id=", "PLAN FRAGMENT", "ExecSummary:", "  Summary:")
    )


def _decode_compressed_log(text: str) -> str | None:
    """Decode a profile log made of base64 + zlib entries, if possible."""
    chunks: list[str] = []
    saw_compressed = False
    for line in text.splitlines():
        for token in line.split():
            if len(token) < 24:
                continue
            try:
                raw = base64.b64decode(token, validate=True)
            except (binascii.Error, ValueError):
                continue
            data = _zlib_decompress(raw)
            if data is None:
                continue
            saw_compressed = True
            if b"Summary:" in data:
                chunks.append(data.decode("utf-8", "replace"))
    if chunks:
        return "\n".join(chunks)
    if saw_compressed:
        raise ValueError(
            "This file contains compressed, Thrift-serialised profile log entries "
            "(binary), not a text profile. Export the profile as text from Impala "
            "(for example with 'impala-shell -q ... --profile' or the web UI) and "
            "run the viewer on that file."
        )
    return None


def _zlib_decompress(data: bytes) -> bytes | None:
    for wbits in (15, 31, -15):
        try:
            return zlib.decompress(data, wbits)
        except zlib.error:
            continue
    return None


# ---------------------------------------------------------------------------
# Query parsing
# ---------------------------------------------------------------------------


def _parse_query(query_id: str, lines: list[str]) -> QueryProfile:
    query = QueryProfile(id=query_id, raw="\n".join(lines))

    summary_index = None
    for index, line in enumerate(lines):
        if _SUMMARY_HEADING_RE.match(line):
            summary_index = index
            break

    if summary_index is not None:
        _parse_summary(query, lines, summary_index + 1)

    _parse_fragment_instances(query, lines)

    if query.plan_root is None and query.exec_stats:
        # ExecSummary-only profile: rebuild the tree from the table indentation.
        root, nodes = _plan_from_stats(query.exec_stats)
        query.plan_root = root
        query.plan_nodes = nodes
    elif query.plan_root is not None:
        query.plan_nodes = _preorder(query.plan_root)
        _attach_stats(query.plan_nodes, query.exec_stats)

    return query


def _parse_summary(query: QueryProfile, lines: list[str], start: int) -> None:
    index = start
    total = len(lines)
    while index < total:
        line = lines[index]
        if not line.strip():
            index += 1
            continue
        if _SECTION_RE.match(line) or _FRAGMENT_SECTION_RE.match(line):
            break

        match = _SUMMARY_KEY_RE.match(line)
        if not match:
            index += 1
            continue

        key = match.group(1).strip()
        value = (match.group(2) or "").strip()
        index += 1

        if key == "Plan":
            block, index = _collect_block(lines, index)
            header, items = _parse_plan(_strip_plan_block(block))
            query.plan_header_lines = header
            root, nodes = _build_tree(items)
            query.plan_root = root
            query.plan_nodes = nodes
            _annotate_fragments(nodes)
        elif key == "ExecSummary":
            block, index = _collect_block(lines, index)
            query.exec_summary_lines = block
            query.exec_stats = _parse_exec_summary(block)
        elif key == "Errors":
            block, index = _collect_block(lines, index)
            query.errors = "\n".join(entry.rstrip() for entry in block).strip()
        elif key in ("Query Timeline", "Query Compilation"):
            block, index = _collect_block(lines, index)
            phases = _parse_phases(block)
            if key == "Query Timeline":
                query.timeline_heading = value
                query.timeline = phases
            else:
                query.compilation_heading = value
                query.compilation = phases
        else:
            query.summary[key] = value


def _collect_block(lines: list[str], start: int) -> tuple[list[str], int]:
    block: list[str] = []
    index = start
    total = len(lines)
    while index < total:
        line = lines[index]
        if (
            _SECTION_RE.match(line)
            or _FRAGMENT_SECTION_RE.match(line)
            or _SUMMARY_KEY_RE.match(line)
        ):
            break
        block.append(line)
        index += 1
    return block, index


def _strip_plan_block(block: list[str]) -> list[str]:
    lines = [line.rstrip() for line in block]

    def is_noise(line: str) -> bool:
        stripped = line.strip()
        return (
            not stripped
            or _SEPARATOR_RE.match(line) is not None
            or stripped.startswith("###")
        )

    while lines and is_noise(lines[0]):
        lines.pop(0)
    while lines and is_noise(lines[-1]):
        lines.pop()
    return lines


def _parse_phases(block: list[str]) -> list[TimelinePhase]:
    raw_phases: list[tuple[int, re.Match[str]]] = []
    for line in block:
        match = _PHASE_RE.match(line)
        if match:
            raw_phases.append((len(match.group(1)), match))
    if not raw_phases:
        return []
    base_indent = raw_phases[0][0]
    phases: list[TimelinePhase] = []
    for indent, match in raw_phases:
        if indent < base_indent:
            continue
        elapsed = match.group(3).strip()
        duration = (match.group(4) or "").strip()
        phases.append(
            TimelinePhase(
                label=match.group(2).strip(),
                elapsed=elapsed,
                duration=duration,
                elapsed_seconds=parse_duration(elapsed),
                duration_seconds=parse_duration(duration),
                depth=max(0, round((indent - base_indent) / 3)),
            )
        )
    return phases


# ---------------------------------------------------------------------------
# Plan tree
# ---------------------------------------------------------------------------


def _parse_plan(lines: list[str]) -> tuple[list[str], list[tuple[int, PlanNode]]]:
    header: list[str] = []
    items: list[tuple[int, PlanNode]] = []
    last_at_depth: dict[int, PlanNode] = {}

    for raw in lines:
        prefix = _PREFIX_RE.match(raw).group(0)
        depth = len(prefix) // 3
        content = raw[len(prefix) :].strip()
        if not content or content == "|":
            continue

        node = _match_plan_node(content)
        if node is not None:
            node.depth = depth
            node.raw_line = raw.rstrip()
            items.append((depth, node))
            last_at_depth[depth] = node
            for stale in [level for level in last_at_depth if level > depth]:
                del last_at_depth[stale]
        else:
            target_depth = depth - 1 if depth > 0 else 0
            target = last_at_depth.get(target_depth)
            if target is not None:
                target.detail_lines.append(raw.rstrip())
            else:
                header.append(raw.rstrip())

    return header, items


def _match_plan_node(content: str) -> PlanNode | None:
    match = _FRAGMENT_RE.match(content)
    if match:
        fragment = match.group(1)
        return PlanNode(
            key=fragment,
            kind="fragment",
            name="PLAN FRAGMENT",
            fragment=fragment,
            fragment_partitioning=(match.group(2) or "").strip(),
            hosts=int(match.group(3)) if match.group(3) else None,
            instances=int(match.group(4)) if match.group(4) else None,
        )

    if content == "JOIN BUILD":
        return PlanNode(key="JOIN BUILD", kind="join_build", name="JOIN BUILD")

    match = _OPERATOR_RE.match(content)
    if match:
        return PlanNode(
            key=match.group(1),
            kind="operator",
            name=match.group(2).strip(),
            op_id=match.group(1),
            variant=(match.group(3) or "").strip(),
        )

    match = _GENERIC_NODE_RE.match(content)
    if match:
        name = match.group(1).strip()
        kind = "sink" if name == "PLAN-ROOT SINK" else "other"
        return PlanNode(
            key=name,
            kind=kind,
            name=name,
            variant=(match.group(2) or "").strip(),
        )

    return None


def _build_tree(items: list[tuple[int, PlanNode]]) -> tuple[PlanNode | None, list[PlanNode]]:
    if not items:
        return None, []

    index = 0
    total = len(items)

    def parse_run(depth: int, parent: PlanNode | None) -> PlanNode:
        nonlocal index
        node = items[index][1]
        index += 1
        node.parent = parent
        if parent is not None:
            parent.children.append(node)

        while index < total and items[index][0] > depth:
            parse_run(items[index][0], node)
        if index < total and items[index][0] == depth:
            parse_run(depth, node)
        return node

    root = parse_run(items[0][0], None)
    while index < total:  # defensive: never drop nodes
        parse_run(items[index][0], root)
    return root, [node for _, node in items]


def _preorder(root: PlanNode) -> list[PlanNode]:
    result: list[PlanNode] = []

    def walk(node: PlanNode) -> None:
        result.append(node)
        for child in node.children:
            walk(child)

    walk(root)
    return result


def _annotate_fragments(nodes: list[PlanNode]) -> None:
    def walk(node: PlanNode, fragment: str | None) -> None:
        if node.kind == "fragment":
            fragment = node.fragment
        node.fragment = fragment
        for child in node.children:
            walk(child, fragment)

    if nodes:
        walk(nodes[0], None)

    seen: dict[str, int] = {}
    for node in nodes:
        if node.kind == "join_build" and node.fragment:
            node.key = f"{node.fragment}:JOIN BUILD"
        base = node.key
        count = seen.get(base, 0)
        seen[base] = count + 1
        if count:
            node.key = f"{base}#{count + 1}"


def _plan_from_stats(stats: list[ExecStat]) -> tuple[PlanNode | None, list[PlanNode]]:
    items: list[tuple[int, PlanNode]] = []
    for stat in stats:
        if stat.name in ("ROOT", "EXCHANGE SENDER", "JOIN BUILD"):
            node = PlanNode(
                key=stat.raw_key,
                kind="fragment",
                name=stat.name,
                fragment=stat.fragment,
                fragment_partitioning="",
            )
        elif stat.op_id:
            node = PlanNode(
                key=stat.raw_key,
                kind="operator",
                name=stat.name,
                op_id=stat.op_id,
            )
        else:
            node = PlanNode(key=stat.raw_key, kind="other", name=stat.name)
        node.depth = stat.depth
        node.stat = stat
        items.append((stat.depth, node))

    root, nodes = _build_tree(items)
    for node in nodes:
        if node.stat is None:
            node.stat = next((s for s in stats if s.raw_key == node.key), None)
    return root, nodes


def _attach_stats(nodes: list[PlanNode], stats: list[ExecStat]) -> None:
    if not stats:
        return
    by_operator: dict[str, ExecStat] = {}
    by_fragment: dict[str, list[ExecStat]] = {}
    for stat in stats:
        if stat.op_id:
            key = normalize_op_id(stat.op_id)
            if key is not None:
                by_operator.setdefault(key, stat)
        if stat.fragment:
            by_fragment.setdefault(stat.fragment, []).append(stat)

    for node in nodes:
        if node.kind == "fragment":
            rows = by_fragment.get(node.fragment or "", [])
            preferred = [s for s in rows if s.name in ("ROOT", "EXCHANGE SENDER", "JOIN BUILD")]
            node.stat = preferred[0] if preferred else (rows[0] if rows else None)
        elif node.kind == "join_build":
            node.stat = next((s for s in stats if s.raw_key == node.key), None)
        elif node.kind == "sink":
            rows = by_fragment.get(node.fragment or "", [])
            node.stat = next((s for s in rows if s.name == "ROOT"), None)
        elif node.op_id:
            node.stat = by_operator.get(normalize_op_id(node.op_id) or "")


# ---------------------------------------------------------------------------
# ExecSummary
# ---------------------------------------------------------------------------


def _parse_exec_summary(lines: list[str]) -> list[ExecStat]:
    header_index = None
    header = ""
    for index, line in enumerate(lines):
        if "Operator" in line and "#Hosts" in line and "#Inst" in line:
            header_index = index
            header = line
            break
    if header_index is None:
        return []

    right_edges: dict[str, int] = {}
    position = 0
    for name, token in _EXEC_COLUMNS:
        found = header.find(token, position)
        if found < 0:
            return []
        right_edges[name] = found + len(token)
        position = found + len(token)

    stats: list[ExecStat] = []
    for line in lines[header_index + 1 :]:
        if not line.strip():
            continue
        if set(line.strip()) <= {"-"}:
            continue
        stat = _parse_exec_row(line, right_edges)
        if stat is not None:
            stats.append(stat)
    return stats


def _split_fields(body: str) -> list[tuple[str, int, int]]:
    """Split a table row on runs of 2+ spaces, keeping values like ``4.01 MB``.

    Returns ``(text, start, end)`` tuples with offsets into *body*.
    """
    fields: list[tuple[str, int, int]] = []
    for token in _TOKEN_RE.finditer(body):
        start, end = token.start(), token.end()
        if fields and start - fields[-1][2] == 1:
            # Single space: same logical value (e.g. "4.01 MB", "SCAN HDFS").
            merged_start = fields[-1][1]
            fields[-1] = (body[merged_start:end], merged_start, end)
        else:
            fields.append((token.group(0), start, end))
    return fields


def _parse_exec_row(row: str, right_edges: dict[str, int]) -> ExecStat | None:
    prefix = _PREFIX_RE.match(row).group(0)
    depth = len(prefix) // 3
    body = row[len(prefix) :]

    fields = _split_fields(body)
    if not fields:
        return None

    operator_text = fields[0][0]
    fragment: str | None = None
    op_id: str | None = None
    name: str
    match = _EXEC_OP_FRAGMENT_RE.match(operator_text)
    if match:
        fragment, name = match.group(1), match.group(2).strip()
    else:
        match = _EXEC_OP_OPERATOR_RE.match(operator_text)
        if not match:
            return None
        op_id, name = match.group(1), match.group(2).strip()

    values: dict[str, str] = {}
    detail = ""
    column = 0
    numeric_columns = [name for name, _ in _EXEC_COLUMNS[:-1]]
    offset = len(prefix)
    for text, start, end in fields[1:]:
        text = text.strip()
        field_end = end + offset
        if column >= len(numeric_columns):
            detail = body[start:].strip()
            break
        while (
            column < len(numeric_columns)
            and field_end > right_edges[numeric_columns[column]] + 2
        ):
            column += 1
        if (
            column < len(numeric_columns)
            and abs(field_end - right_edges[numeric_columns[column]]) <= 2
        ):
            values[numeric_columns[column]] = text
            column += 1
        else:
            detail = body[start:].strip()
            break

    raw_key = f"{fragment}:{name}" if fragment else f"{op_id}:{name}"
    hosts = values.get("hosts", "")
    instances = values.get("instances", "")

    return ExecStat(
        raw_key=raw_key,
        fragment=fragment,
        op_id=op_id,
        name=name,
        hosts=int(hosts) if hosts.isdigit() else None,
        instances=int(instances) if instances.isdigit() else None,
        avg_time=values.get("avg_time", ""),
        max_time=values.get("max_time", ""),
        rows=values.get("rows", ""),
        est_rows=values.get("est_rows", ""),
        peak_mem=values.get("peak_mem", ""),
        est_peak_mem=values.get("est_peak_mem", ""),
        detail=detail.strip(),
        avg_seconds=parse_duration(values.get("avg_time")),
        max_seconds=parse_duration(values.get("max_time")),
        rows_value=parse_count(values.get("rows")),
        est_rows_value=parse_count(values.get("est_rows")),
        peak_mem_bytes=parse_bytes(values.get("peak_mem")),
        est_peak_mem_bytes=parse_bytes(values.get("est_peak_mem")),
        depth=depth,
    )


# ---------------------------------------------------------------------------
# Per-instance fragment profiles
# ---------------------------------------------------------------------------


def _parse_fragment_instances(query: QueryProfile, lines: list[str]) -> None:
    fragment: str | None = None
    instance: InstanceRecord | None = None
    node_key: str | None = None
    node_indent = 0

    for raw in lines:
        match = _FRAGMENT_SECTION_RE.match(raw)
        if match:
            fragment = match.group(1)
            query.fragment_instances.setdefault(fragment, [])
            instance = None
            node_key = None
            continue
        if fragment is None:
            continue

        match = _INSTANCE_RE.match(raw)
        if match:
            instance = InstanceRecord(
                fragment=fragment,
                instance_id=match.group(1),
                host=match.group(2).strip(),
            )
            query.fragment_instances[fragment].append(instance)
            node_key = None
            continue
        if instance is None:
            continue

        match = _NODE_BLOCK_RE.match(raw)
        if match:
            node_indent = len(match.group(1))
            node_name = match.group(2)
            node_key = "sender" if "sender" in node_name.lower() else normalize_op_id(match.group(3))
            if node_key is not None:
                instance.nodes.setdefault(node_key, {})
            continue

        match = _COUNTER_RE.match(raw)
        if not match:
            continue
        indent = len(match.group(1))
        name = match.group(2)
        value = match.group(3).strip()
        if node_key is not None and indent == node_indent + 3:
            # Operator / sender counters are printed as ``           - Name: value``.
            instance.nodes[node_key][name] = value
        elif indent == 9 and not any(k != "instance" for k in instance.nodes):
            # Instance-level counters (TotalTime, PeakMemoryUsage, RowsProduced)
            # sit at 8 spaces + "- " before the first node block.
            instance.nodes.setdefault("instance", {})[name] = value
