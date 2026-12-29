"""impala-profile-graph: parse Apache Impala query profiles and render an interactive execution graph."""

from __future__ import annotations

__version__ = "0.1.0"

from .graph import build_document_payload, build_query_payload
from .model import (
    ExecStat,
    InstanceRecord,
    PlanNode,
    ProfileDocument,
    QueryProfile,
    TimelinePhase,
)
from .parser import load_profile, parse_profile_text
from .render import render_html

__all__ = [
    "__version__",
    "ExecStat",
    "InstanceRecord",
    "PlanNode",
    "ProfileDocument",
    "QueryProfile",
    "TimelinePhase",
    "build_document_payload",
    "build_query_payload",
    "load_profile",
    "parse_profile_text",
    "render_html",
]
