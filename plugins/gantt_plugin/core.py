"""Gantt chart plugin for Apache Airflow 2.10.x — core module of the package.

The plugin adds a "Gantt" item to the Browse menu.

* ``/gantt/`` — a 24-hour timeline for the selected date (today by default, in
  Airflow's configured timezone) with one compact lane per DAG run. Row height
  auto-fits the viewport so ~50+ runs stay on screen; beyond that the list
  scrolls vertically inside the card with a sticky time axis. Horizontal zoom.
* ``/gantt/run/?dag_id=...&run_id=...`` — task Gantt of one DAG run on a
  timeline scaled to the run's own start/end window, with run metadata in a
  compact card head (no hero/summary panels).
* ``/gantt/task/?dag_id=...&run_id=...&task_id=...`` — Gantt of the SQL queries
  recorded in the task log (``GANTT_SQL`` markers, see ``recorder.py``).
* ``/gantt/query/?queryid=...`` — interactive Impala execution graph built from
  the profile stored in the ``iquery`` table (vendored ``impala/`` subpackage).

Package layout: ``core.py`` (this module), ``recorder.py``, ``impala/``
(vendored impala-profile-graph), ``assets/`` (templates + static). Registered
through ``plugins/gantt_plugin_entry.py``; the package is excluded from
Airflow's by-stem plugin scan via ``plugins/.airflowignore``.

Compatible with Apache Airflow 2.10.x (Flask-AppBuilder UI).
"""

from __future__ import annotations

import json
import logging
import os
import re
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Iterable

import jinja2
import pendulum
from airflow.configuration import conf
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance
from airflow.plugins_manager import AirflowPlugin
from airflow.settings import Session
from airflow.www.auth import has_access_view
from flask import Blueprint, Response, abort, current_app, escape, redirect, render_template, request, url_for
from sqlalchemy import text as sa_text

from .recorder import SQL_LOG_PREFIX

log = logging.getLogger(__name__)

UTC = timezone.utc
TICKS_PER_DAY = 12  # one tick every 2 hours on the day timeline
DETAIL_TICK_INTERVALS = 4  # 5 ticks on the run-detail task timeline
MIN_BAR_SIDE_PCT = 0.5  # keeps tiny bars near the edge of a window visible

# Known Airflow states and the CSS suffix used for them. Unknown states fall
# back to the neutral "unknown" palette but keep their original name in texts.
_STATE_CSS = {
    "success": "success",
    "running": "running",
    "failed": "failed",
    "queued": "queued",
    "up_for_retry": "up-for-retry",
    "up_for_reschedule": "up-for-reschedule",
    "deferred": "deferred",
    "restarting": "restarting",
    "scheduled": "scheduled",
    "skipped": "skipped",
    "upstream_failed": "upstream-failed",
    "removed": "removed",
    "shutdown": "shutdown",
    "none": "unknown",
}

_STATE_COLORS = {
    "success": "#16a34a",
    "running": "#2563eb",
    "failed": "#dc2626",
    "queued": "#7c3aed",
    "up-for-retry": "#d97706",
    "up-for-reschedule": "#0891b2",
    "deferred": "#9333ea",
    "restarting": "#ea580c",
    "scheduled": "#64748b",
    "skipped": "#db2777",
    "upstream-failed": "#c2410c",
    "removed": "#64748b",
    "shutdown": "#475569",
    "unknown": "#64748b",
}

_LEGEND_ORDER = [
    "running",
    "success",
    "failed",
    "up_for_retry",
    "up_for_reschedule",
    "deferred",
    "restarting",
    "queued",
    "scheduled",
    "skipped",
    "upstream_failed",
    "removed",
    "shutdown",
    "none",
]

_MONTHS_GENITIVE = [
    "января",
    "февраля",
    "марта",
    "апреля",
    "мая",
    "июня",
    "июля",
    "августа",
    "сентября",
    "октября",
    "ноября",
    "декабря",
]
_WEEKDAYS = [
    "понедельник",
    "вторник",
    "среда",
    "четверг",
    "пятница",
    "суббота",
    "воскресенье",
]

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


# ---------------------------------------------------------------------------
# Small formatting / time helpers (pure functions, unit-tested)
# ---------------------------------------------------------------------------


def _to_utc(value: datetime | None) -> datetime | None:
    """Return a stdlib timezone-aware UTC datetime. Naive values are treated as UTC.

    Always coerces to ``datetime`` with ``datetime.timezone.utc`` so comparisons
    never mix stdlib datetimes and pendulum ``DateTime`` objects.
    """
    if value is None:
        return None
    if value.tzinfo is None:
        converted = value
    else:
        converted = value.astimezone(UTC)
    return datetime(
        converted.year,
        converted.month,
        converted.day,
        converted.hour,
        converted.minute,
        converted.second,
        converted.microsecond,
        tzinfo=UTC,
    )


def get_airflow_timezone():
    """Timezone configured in [core] default_timezone (fallback: UTC)."""
    raw = (conf.get("core", "default_timezone", fallback="utc") or "utc").strip()
    if raw.lower() == "system":
        return pendulum.local_timezone()
    if raw.upper() == "UTC":
        return pendulum.timezone("UTC")
    try:
        return pendulum.timezone(raw)
    except Exception:  # pragma: no cover - defensive, depends on env config
        log.warning("Gantt plugin: unknown Airflow timezone %r, falling back to UTC", raw)
        return pendulum.timezone("UTC")


def day_bounds_utc(selected: date, tz) -> tuple[datetime, datetime]:
    """UTC instants of local midnight for ``selected`` and the next day."""
    start_local = pendulum.datetime(selected.year, selected.month, selected.day, 0, 0, 0, tz=tz)
    end_local = start_local.add(days=1)
    return _to_utc(start_local), _to_utc(end_local)


def resolve_selected_date(raw_value: str | None, today: date) -> tuple[date, str | None]:
    """Parse the ``date`` query parameter; fall back to today with a message."""
    if raw_value is None or not str(raw_value).strip():
        return today, None
    raw = str(raw_value).strip()
    shown = raw if len(raw) <= 32 else raw[:29] + "..."
    if not _DATE_RE.match(raw):
        return today, f"Некорректный формат даты «{shown}». Ожидается ГГГГ-ММ-ДД — показан текущий день."
    try:
        parsed = date.fromisoformat(raw)
    except ValueError:
        return today, f"Дата «{shown}» не существует — показан текущий день."
    return parsed, None


def format_duration(seconds: float | None) -> str:
    """Human readable duration in Russian, e.g. ``2 мин 15 с``."""
    if seconds is None:
        return "—"
    try:
        seconds = float(seconds)
    except (TypeError, ValueError):
        return "—"
    if seconds < 0:
        seconds = 0.0
    if seconds == 0:
        return "0 с"
    if seconds < 1:
        return f"{max(1, int(round(seconds * 1000)))} мс"
    total = int(seconds)
    if total < 60:
        return f"{total} с"
    minutes, sec = divmod(total, 60)
    if minutes < 60:
        return f"{minutes} мин" + (f" {sec} с" if sec else "")
    hours, minutes = divmod(minutes, 60)
    if hours < 24:
        return f"{hours} ч" + (f" {minutes} мин" if minutes else "")
    days, hours = divmod(hours, 24)
    return f"{days} д" + (f" {hours} ч" if hours else "")


def format_date_ru(value: date) -> str:
    return f"{value.day} {_MONTHS_GENITIVE[value.month - 1]} {value.year}"


def format_date_long_ru(value: date) -> str:
    return f"{_WEEKDAYS[value.weekday()]}, {format_date_ru(value)}"


def format_utc_offset(dt: datetime) -> str:
    offset = dt.utcoffset() or timedelta(0)
    total_minutes = int(offset.total_seconds() // 60)
    sign = "+" if total_minutes >= 0 else "-"
    hours, minutes = divmod(abs(total_minutes), 60)
    return f"UTC{sign}{hours:02d}:{minutes:02d}"


def _format_full(value: datetime | None, tz) -> str:
    dt = _to_utc(value)
    if dt is None:
        return "—"
    return dt.astimezone(tz).strftime("%d.%m.%Y %H:%M:%S")


def _format_hm(value: datetime | None, tz, reference_day: date) -> str:
    """Compact ``HH:MM`` for the run list; other dates get a ``DD.MM`` prefix."""
    dt = _to_utc(value)
    if dt is None:
        return "—"
    local = dt.astimezone(tz)
    if local.date() == reference_day:
        return local.strftime("%H:%M")
    return local.strftime("%d.%m %H:%M")


def _state(obj: Any) -> str:
    raw = getattr(obj, "state", None)
    if raw is None:
        return "none"
    raw = getattr(raw, "value", raw)
    return str(raw).strip().lower() or "none"


def _as_str(value: Any, default: str = "") -> str:
    if value is None:
        return default
    raw = getattr(value, "value", value)
    return str(raw)


def state_to_css(state: str) -> str:
    return _STATE_CSS.get(state, "unknown")


def _ordered_legend(states: Iterable[str]) -> list[dict[str, str]]:
    known_order = {name: index for index, name in enumerate(_LEGEND_ORDER)}
    ordered = sorted(set(states), key=lambda name: (known_order.get(name, len(known_order)), name))
    return [{"state": name, "state_css": state_to_css(name)} for name in ordered]


def _tip(title: str, subtitle: str, state: str, rows: Iterable[tuple[str, Any]]) -> dict[str, Any]:
    css = state_to_css(state)
    clean_rows = [[label, str(value)] for label, value in rows if value not in (None, "")]
    return {
        "title": title,
        "subtitle": subtitle,
        "state": state,
        "color": _STATE_COLORS.get(css, _STATE_COLORS["unknown"]),
        "rows": clean_rows,
    }


# ---------------------------------------------------------------------------
# Data model for the templates
# ---------------------------------------------------------------------------


@dataclass
class GanttBar:
    left: float  # percent of the window (selected day or run window)
    width: float  # percent of the window
    state: str
    state_css: str
    tip: dict[str, Any]
    label: str = ""
    is_instant: bool = False


@dataclass
class GanttTask:
    task_id: str
    display_name: str
    map_index: int | None
    operator: str
    state: str
    state_css: str
    duration_label: str
    bar: GanttBar | None
    tip: dict[str, Any] | None = None
    started: bool = True


@dataclass
class GanttRun:
    dag_id: str
    run_id: str
    run_type: str
    state: str
    state_css: str
    range_label: str
    duration_label: str
    bar: GanttBar | None
    tip: dict[str, Any]


@dataclass
class GanttSqlQuery:
    sql: str
    sql_short: str
    state: str
    state_css: str
    duration_label: str
    rows_affected: int | None
    error: str
    queryid: str
    bar: GanttBar | None
    tip: dict[str, Any]


def _visible_interval(
    start: datetime | None, end: datetime | None, window_start: datetime, window_end: datetime
) -> tuple[datetime, datetime, bool] | None:
    """Clip an interval to the window. Returns (visible_start, visible_end, clipped)."""
    start = _to_utc(start)
    end = _to_utc(end)
    if start is None:
        return None
    if end is None or end < start:
        end = start
    # A zero-length event exactly at the window start belongs to the window.
    if start == end == window_start:
        return window_start, window_start, False
    if start >= window_end or end <= window_start:
        return None
    visible_start = max(start, window_start)
    visible_end = min(end, window_end)
    if visible_end < visible_start:
        return None
    clipped = visible_start > start or visible_end < end
    return visible_start, visible_end, clipped


def _make_bar(
    *,
    start: datetime,
    end: datetime,
    window_start: datetime,
    window_end: datetime,
    state: str,
    tip: dict[str, Any],
    label: str = "",
) -> GanttBar | None:
    visible = _visible_interval(start, end, window_start, window_end)
    if visible is None:
        return None
    visible_start, visible_end, _clipped = visible
    total_seconds = max((window_end - window_start).total_seconds(), 1.0)
    left = (visible_start - window_start).total_seconds() / total_seconds * 100.0
    width = (visible_end - visible_start).total_seconds() / total_seconds * 100.0
    width = max(0.0, min(width, 100.0))
    left = max(0.0, min(left, 100.0))
    # Very short bars get CSS min-width; nudge them left if they sit at the
    # right edge so they are not clipped away by the track.
    display_left = min(left, max(0.0, 100.0 - max(width, MIN_BAR_SIDE_PCT)))
    css_state = state_to_css(state)
    return GanttBar(
        left=round(display_left, 4),
        width=round(width, 4),
        state=state,
        state_css=css_state,
        tip=tip,
        label=label,
        is_instant=(visible_end - visible_start).total_seconds() < 0.5,
    )


def _task_sort_key(ti: Any) -> tuple:
    start = _to_utc(getattr(ti, "start_date", None))
    map_index = getattr(ti, "map_index", -1)
    if not isinstance(map_index, int):
        map_index = -1
    return (
        start is None,
        start or datetime.max.replace(tzinfo=UTC),
        str(getattr(ti, "task_id", "")),
        map_index,
    )


def _task_display_fields(ti: Any) -> tuple[str, str, int | None, str, int | None]:
    """Return (task_id, display_name, map_index, operator, try_number)."""
    task_id = str(getattr(ti, "task_id", ""))
    map_index_raw = getattr(ti, "map_index", None)
    map_index: int | None = None
    if isinstance(map_index_raw, int) and map_index_raw >= 0:
        map_index = map_index_raw
    display_name = task_id if map_index is None else f"{task_id} [{map_index}]"
    operator = _as_str(getattr(ti, "operator", None)).strip()
    try_number_raw = getattr(ti, "try_number", None)
    try_number = try_number_raw if isinstance(try_number_raw, int) and try_number_raw > 0 else None
    return task_id, display_name, map_index, operator, try_number


def _run_timing(run: Any, tz, now: datetime) -> dict[str, Any]:
    """Timing fields shared by the run list and the run detail page."""
    run_start = _to_utc(getattr(run, "start_date", None))
    if run_start is None:
        raise ValueError("DAG run has no start_date")
    stored_end = _to_utc(getattr(run, "end_date", None))
    if stored_end is None:
        effective_end = max(now, run_start)
        end_text = "выполняется"
        is_running = True
    else:
        effective_end = max(stored_end, run_start)
        end_text = _format_full(stored_end, tz)
        is_running = False
    seconds = max((effective_end - run_start).total_seconds(), 0.0)
    return {
        "start": run_start,
        "stored_end": stored_end,
        "effective_end": effective_end,
        "end_text": end_text,
        "is_running": is_running,
        "seconds": seconds,
        "duration_label": format_duration(seconds),
    }


def build_gantt_data(
    runs: Iterable[Any],
    *,
    day_start: datetime,
    day_end: datetime,
    tz,
    now: datetime,
) -> dict[str, Any]:
    """Turn Airflow DagRun objects (or test doubles) into view data for the day chart."""
    day_start = _to_utc(day_start)
    day_end = _to_utc(day_end)
    now = _to_utc(now)
    if day_start is None or day_end is None or now is None or day_end <= day_start:
        raise ValueError("day_start, day_end and now must be valid datetimes and day_end > day_start")
    reference_day = day_start.astimezone(tz).date()

    def _run_sort_key(run: Any) -> tuple:
        start = _to_utc(getattr(run, "start_date", None))
        return (
            start is None,
            start or datetime.max.replace(tzinfo=UTC),
            str(getattr(run, "dag_id", "")),
            str(getattr(run, "run_id", "")),
        )

    run_groups: list[GanttRun] = []
    run_states: Counter[str] = Counter()
    seen_states: set[str] = set()
    unique_dags: set[str] = set()
    failed_runs = 0
    active_runs = 0

    for run in sorted(runs, key=_run_sort_key):
        run_start = _to_utc(getattr(run, "start_date", None))
        if run_start is None:
            continue

        dag_id = str(getattr(run, "dag_id", ""))
        run_id = str(getattr(run, "run_id", ""))
        run_state = _state(run)
        run_css = state_to_css(run_state)
        run_type = _as_str(getattr(run, "run_type", None), "—")
        timing = _run_timing(run, tz, now)
        effective_end = timing["effective_end"]
        is_running = timing["is_running"]
        run_duration = timing["duration_label"]

        run_clip = _visible_interval(run_start, effective_end, day_start, day_end)
        if run_clip is None:
            # Defensive: the DB query already limits runs to the selected day.
            continue

        logical_raw = getattr(run, "logical_date", None) or getattr(run, "execution_date", None)
        start_short = _format_hm(run_start, tz, reference_day)
        if is_running:
            range_label = f"{start_short} → сейчас"
        else:
            range_label = f"{start_short} – {_format_hm(timing['stored_end'], tz, reference_day)}"

        run_tip_rows: list[tuple[str, Any]] = [
            ("Тип запуска", run_type),
            ("Статус", run_state),
            ("Логическая дата", _format_full(logical_raw, tz)),
            ("Старт", _format_full(run_start, tz)),
            ("Окончание", timing["end_text"]),
            ("Длительность", run_duration),
        ]
        if run_clip[2]:
            run_tip_rows.append(("В окне дня", "полоса обрезана по границам суток"))
        run_tip = _tip(dag_id, run_id, run_state, run_tip_rows)
        run_bar = _make_bar(
            start=run_start,
            end=effective_end,
            window_start=day_start,
            window_end=day_end,
            state=run_state,
            tip=run_tip,
            label=run_duration,
        )
        if run_bar is None:
            continue

        run_groups.append(
            GanttRun(
                dag_id=dag_id,
                run_id=run_id,
                run_type=run_type,
                state=run_state,
                state_css=run_css,
                range_label=range_label,
                duration_label=run_duration,
                bar=run_bar,
                tip=run_tip,
            )
        )
        run_states[run_state] += 1
        seen_states.add(run_state)
        unique_dags.add(dag_id)
        if run_state == "failed":
            failed_runs += 1
        if run_state in ("running", "queued"):
            active_runs += 1

    bars = [group.bar for group in run_groups if group.bar is not None]
    if bars:
        focus_pct = (min(bar.left for bar in bars) + max(bar.left + bar.width for bar in bars)) / 2.0
        focus_pct = max(0.0, min(100.0, focus_pct))
    else:
        focus_pct = 50.0

    return {
        "runs": run_groups,
        "run_groups": run_groups,  # explicit alias, convenient in templates/tests
        "legend": _ordered_legend(seen_states),
        "focus_pct": round(focus_pct, 4),
        "summary": {
            "runs": len(run_groups),
            "dags": len(unique_dags),
            "active": active_runs,
            "failed_runs": failed_runs,
        },
        "run_states": dict(run_states),
    }


def build_ticks() -> list[dict[str, Any]]:
    """13 evenly spaced labels of the local-day axis: 00:00, 02:00, ... 24:00."""
    ticks: list[dict[str, Any]] = []
    for index in range(TICKS_PER_DAY):
        ticks.append(
            {
                "left": round(index * 100.0 / TICKS_PER_DAY, 4),
                "label": f"{index * 2:02d}:00",
                "edge": "start" if index == 0 else "",
            }
        )
    ticks.append({"left": 100.0, "label": "24:00", "edge": "end"})
    return ticks


def build_run_ticks(
    window_start: datetime, window_end: datetime, tz, intervals: int = DETAIL_TICK_INTERVALS
) -> list[dict[str, Any]]:
    """Evenly spaced local-time ticks for an arbitrary window (run detail chart)."""
    start = _to_utc(window_start)
    end = _to_utc(window_end)
    if start is None or end is None or end <= start or intervals < 1:
        raise ValueError("window_start, window_end and intervals must define a positive window")
    total_seconds = (end - start).total_seconds()
    start_local = start.astimezone(tz)
    end_local = end.astimezone(tz)
    if start_local.date() == end_local.date() and total_seconds <= 86400:
        fmt = "%H:%M:%S"
    else:
        fmt = "%d.%m %H:%M"
    ticks: list[dict[str, Any]] = []
    for index in range(intervals + 1):
        left = index * 100.0 / intervals
        moment = start + timedelta(seconds=total_seconds * index / intervals)
        edge = "start" if index == 0 else ("end" if index == intervals else "")
        ticks.append(
            {
                "left": round(left, 4),
                "label": moment.astimezone(tz).strftime(fmt),
                "edge": edge,
            }
        )
    return ticks


def build_view_model(
    *,
    selected_date: date,
    runs: Iterable[Any],
    now: datetime,
    tz,
    today: date,
    error: str | None = None,
) -> dict[str, Any]:
    """Build the full Jinja context for the day chart page."""
    now_utc = _to_utc(now)
    if now_utc is None:
        raise ValueError("now is required")
    day_start_utc, day_end_utc = day_bounds_utc(selected_date, tz)
    data = build_gantt_data(
        runs,
        day_start=day_start_utc,
        day_end=day_end_utc,
        tz=tz,
        now=now_utc,
    )
    now_local = now_utc.astimezone(tz)
    is_today = selected_date == today
    day_seconds = max((day_end_utc - day_start_utc).total_seconds(), 1.0)
    if is_today:
        now_pct_raw = (now_utc - day_start_utc).total_seconds() / day_seconds * 100.0
        now_pct = round(max(0.0, min(100.0, now_pct_raw)), 4)
        if now_pct < 6.0:
            now_chip_class = "is-start"
        elif now_pct > 94.0:
            now_chip_class = "is-end"
        else:
            now_chip_class = ""
    else:
        now_pct = 0.0
        now_chip_class = ""

    tz_name = getattr(tz, "name", None) or str(tz) or "UTC"
    return {
        **data,
        "selected_date": selected_date,
        "selected_date_iso": selected_date.isoformat(),
        "selected_date_label": format_date_ru(selected_date),
        "selected_date_long": format_date_long_ru(selected_date),
        "today_iso": today.isoformat(),
        "is_today": is_today,
        "prev_date_iso": (selected_date - timedelta(days=1)).isoformat(),
        "next_date_iso": (selected_date + timedelta(days=1)).isoformat(),
        "timezone_name": tz_name,
        "timezone_offset": format_utc_offset(now_local),
        "timezone_short": now_local.strftime("%Z") or tz_name,
        "ticks": build_ticks(),
        "show_now_line": is_today,
        "now_pct": now_pct,
        "now_label": now_local.strftime("%H:%M"),
        "now_chip_class": now_chip_class,
        "generated_at": now_local.strftime("%d.%m.%Y %H:%M:%S"),
        "error": error,
    }


def build_run_detail(
    run: Any,
    task_instances: Iterable[Any],
    *,
    tz,
    now: datetime,
) -> dict[str, Any]:
    """Build the Jinja context for the run detail page (task Gantt chart)."""
    now_utc = _to_utc(now)
    if now_utc is None:
        raise ValueError("now is required")
    timing = _run_timing(run, tz, now_utc)
    run_start = timing["start"]
    effective_end = timing["effective_end"]
    is_running = timing["is_running"]
    # Guarantee a positive window so instant runs/tasks still get sane percentages.
    window_start = run_start
    window_end = max(effective_end, run_start + timedelta(seconds=1))
    window_seconds = (window_end - window_start).total_seconds()

    dag_id = str(getattr(run, "dag_id", ""))
    run_id = str(getattr(run, "run_id", ""))
    run_state = _state(run)
    run_css = state_to_css(run_state)
    run_type = _as_str(getattr(run, "run_type", None), "—")
    logical_raw = getattr(run, "logical_date", None) or getattr(run, "execution_date", None)
    if timing["is_running"]:
        range_full = f"{_format_full(run_start, tz)} → сейчас"
    else:
        range_full = f"{_format_full(run_start, tz)} – {timing['end_text']}"

    raw_tis = sorted(task_instances, key=_task_sort_key)
    task_rows: list[GanttTask] = []
    task_states: Counter[str] = Counter()
    seen_states: set[str] = set()

    for ti in raw_tis:
        task_id, display_name, map_index, operator, try_number = _task_display_fields(ti)
        task_state = _state(ti)
        task_css = state_to_css(task_state)
        task_states[task_state] += 1
        seen_states.add(task_state)
        task_start = _to_utc(getattr(ti, "start_date", None))

        if task_start is None:
            # Task never started (scheduled/queued/upstream_failed/skipped):
            # keep the row for a complete run picture, but there is no bar.
            task_rows.append(
                GanttTask(
                    task_id=task_id,
                    display_name=display_name,
                    map_index=map_index,
                    operator=operator,
                    state=task_state,
                    state_css=task_css,
                    duration_label="—",
                    bar=None,
                    tip=None,
                    started=False,
                )
            )
            continue

        task_stored_end = _to_utc(getattr(ti, "end_date", None))
        if task_stored_end is None:
            task_effective_end = max(now_utc, task_start)
            task_end_text = "выполняется"
        else:
            task_effective_end = max(task_stored_end, task_start)
            task_end_text = _format_full(task_stored_end, tz)
        task_seconds = max((task_effective_end - task_start).total_seconds(), 0.0)
        task_duration = format_duration(task_seconds)
        task_visible = _visible_interval(task_start, task_effective_end, window_start, window_end)
        task_clipped = bool(task_visible and task_visible[2])

        tip_rows: list[tuple[str, Any]] = [
            ("Оператор", operator),
            ("Статус", task_state),
            ("Попытка", str(try_number) if try_number is not None else ""),
            ("Старт", _format_full(task_start, tz)),
            ("Окончание", task_end_text),
            ("Длительность", task_duration),
        ]
        if task_clipped:
            tip_rows.append(("В окне запуска", "полоса обрезана по границам запуска"))
        task_tip = _tip(display_name, f"{dag_id} / {run_id}", task_state, tip_rows)

        task_bar = None
        if task_visible is not None:
            task_bar = _make_bar(
                start=task_start,
                end=task_effective_end,
                window_start=window_start,
                window_end=window_end,
                state=task_state,
                tip=task_tip,
                label=task_duration,
            )
        task_rows.append(
            GanttTask(
                task_id=task_id,
                display_name=display_name,
                map_index=map_index,
                operator=operator,
                state=task_state,
                state_css=task_css,
                duration_label=task_duration,
                bar=task_bar,
                tip=task_tip,
                started=True,
            )
        )

    bars = [task.bar for task in task_rows if task.bar is not None]
    if bars:
        focus_pct = (min(bar.left for bar in bars) + max(bar.left + bar.width for bar in bars)) / 2.0
        focus_pct = max(0.0, min(100.0, focus_pct))
    else:
        focus_pct = 50.0

    now_local = now_utc.astimezone(tz)
    if is_running:
        now_pct_raw = (now_utc - window_start).total_seconds() / max(window_seconds, 1.0) * 100.0
        now_pct = round(max(0.0, min(100.0, now_pct_raw)), 4)
        if now_pct < 6.0:
            now_chip_class = "is-start"
        elif now_pct > 94.0:
            now_chip_class = "is-end"
        else:
            now_chip_class = ""
    else:
        now_pct = 0.0
        now_chip_class = ""

    tz_name = getattr(tz, "name", None) or str(tz) or "UTC"
    return {
        "dag_id": dag_id,
        "run_id": run_id,
        "state": run_state,
        "state_css": run_css,
        "run_type": run_type,
        "start_text": _format_full(run_start, tz),
        "end_text": timing["end_text"],
        "range_full": range_full,
        "logical_date_text": _format_full(logical_raw, tz),
        "duration_label": timing["duration_label"],
        "is_running": is_running,
        "tasks": task_rows,
        "legend": _ordered_legend(seen_states),
        "summary": {
            "tasks": len(raw_tis),
            "success": task_states.get("success", 0),
            "running": task_states.get("running", 0),
            "failed": task_states.get("failed", 0),
        },
        "task_states": dict(task_states),
        "ticks": build_run_ticks(window_start, window_end, tz),
        "focus_pct": round(focus_pct, 4),
        "show_now_line": is_running,
        "now_pct": now_pct,
        "now_chip_class": now_chip_class,
        "now_label": now_local.strftime("%H:%M:%S"),
        "timezone_name": tz_name,
        "timezone_offset": format_utc_offset(now_local),
        "generated_at": now_local.strftime("%d.%m.%Y %H:%M:%S"),
    }


# ---------------------------------------------------------------------------
# Task SQL detail (GANTT_SQL markers in the task log)
# ---------------------------------------------------------------------------

def _parse_iso(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return _to_utc(datetime.fromisoformat(value.replace("Z", "+00:00")))
    except ValueError:
        return None


def parse_sql_log(text: str) -> list[dict[str, Any]]:
    """Extract GANTT_SQL markers from a task log; garbage lines are skipped.

    Airflow re-logs captured stdout with its own prefix (timestamp, source
    file, level), so the marker is searched anywhere inside the line.
    """
    queries: list[dict[str, Any]] = []
    for line in (text or "").splitlines():
        marker_at = line.find(SQL_LOG_PREFIX)
        if marker_at < 0:
            continue
        try:
            payload = json.loads(line[marker_at + len(SQL_LOG_PREFIX):])
        except ValueError:
            continue
        if not isinstance(payload, dict):
            continue
        sql = payload.get("sql")
        start = _parse_iso(payload.get("start"))
        if not isinstance(sql, str) or not sql.strip() or start is None:
            continue
        end = _parse_iso(payload.get("end")) or start
        state = payload.get("state")
        if not isinstance(state, str) or not state:
            state = "success"
        rows = payload.get("rows")
        error = payload.get("error")
        queryid = payload.get("queryid")
        queries.append(
            {
                "sql": sql,
                "start": start,
                "end": max(end, start),
                "state": state,
                "rows": rows if isinstance(rows, int) else None,
                "error": error if isinstance(error, str) else "",
                "queryid": queryid.strip() if isinstance(queryid, str) else "",
            }
        )
    return queries


def task_log_path(ti: Any) -> str:
    """Path of the task log file, rendered like Airflow's FileTaskHandler."""
    template = conf.get("logging", "log_filename_template")
    try_number = getattr(ti, "try_number", 1) or 1
    filename = jinja2.Template(template).render(ti=ti, try_number=try_number)
    return os.path.join(conf.get("logging", "base_log_folder"), filename)


def build_task_sql_detail(
    ti: Any,
    queries: Iterable[dict[str, Any]],
    *,
    tz,
    now: datetime,
) -> dict[str, Any]:
    """Build the Jinja context for the task SQL Gantt page."""
    now_utc = _to_utc(now)
    if now_utc is None:
        raise ValueError("now is required")
    task_start = _to_utc(getattr(ti, "start_date", None))
    if task_start is None:
        raise ValueError("task has no start_date")
    stored_end = _to_utc(getattr(ti, "end_date", None))
    if stored_end is None:
        effective_end = max(now_utc, task_start)
        end_text = "выполняется"
        is_running = True
    else:
        effective_end = max(stored_end, task_start)
        end_text = _format_full(stored_end, tz)
        is_running = False
    window_start = task_start
    window_end = max(effective_end, task_start + timedelta(seconds=1))
    window_seconds = (window_end - window_start).total_seconds()
    task_seconds = max((effective_end - task_start).total_seconds(), 0.0)

    dag_id = str(getattr(ti, "dag_id", ""))
    run_id = str(getattr(ti, "run_id", ""))
    task_id, display_name, map_index, operator, try_number = _task_display_fields(ti)
    task_state = _state(ti)
    task_css = state_to_css(task_state)

    query_rows: list[GanttSqlQuery] = []
    query_states: Counter[str] = Counter()
    seen_states: set[str] = set()
    for query in sorted(queries, key=lambda q: (q["start"], q["sql"])):
        q_start = query["start"]
        q_end = max(query["end"], q_start)
        q_seconds = max((q_end - q_start).total_seconds(), 0.0)
        q_duration = format_duration(q_seconds)
        q_state = query["state"]
        q_css = state_to_css(q_state)
        query_states[q_state] += 1
        seen_states.add(q_state)
        sql_short = " ".join(query["sql"].split())
        visible = _visible_interval(q_start, q_end, window_start, window_end)
        clipped = bool(visible and visible[2])

        tip_rows: list[tuple[str, Any]] = [
            ("SQL", query["sql"]),
            ("Статус", q_state),
            ("Старт", _format_full(q_start, tz)),
            ("Окончание", _format_full(q_end, tz)),
            ("Длительность", q_duration),
            ("Строк", query["rows"] if query["rows"] is not None else ""),
            ("Ошибка", query["error"]),
            ("Query ID", query["queryid"]),
        ]
        if clipped:
            tip_rows.append(("В окне задачи", "полоса обрезана по границам задачи"))
        tip = _tip(sql_short, f"{dag_id} / {run_id} / {display_name}", q_state, tip_rows)

        bar = None
        if visible is not None:
            bar = _make_bar(
                start=q_start,
                end=q_end,
                window_start=window_start,
                window_end=window_end,
                state=q_state,
                tip=tip,
                label=q_duration,
            )
        query_rows.append(
            GanttSqlQuery(
                sql=query["sql"],
                sql_short=sql_short,
                state=q_state,
                state_css=q_css,
                duration_label=q_duration,
                rows_affected=query["rows"],
                error=query["error"],
                queryid=query["queryid"],
                bar=bar,
                tip=tip,
            )
        )

    bars = [row.bar for row in query_rows if row.bar is not None]
    if bars:
        focus_pct = (min(bar.left for bar in bars) + max(bar.left + bar.width for bar in bars)) / 2.0
        focus_pct = max(0.0, min(100.0, focus_pct))
    else:
        focus_pct = 50.0

    now_local = now_utc.astimezone(tz)
    if is_running:
        now_pct_raw = (now_utc - window_start).total_seconds() / max(window_seconds, 1.0) * 100.0
        now_pct = round(max(0.0, min(100.0, now_pct_raw)), 4)
        if now_pct < 6.0:
            now_chip_class = "is-start"
        elif now_pct > 94.0:
            now_chip_class = "is-end"
        else:
            now_chip_class = ""
    else:
        now_pct = 0.0
        now_chip_class = ""

    tz_name = getattr(tz, "name", None) or str(tz) or "UTC"
    return {
        "dag_id": dag_id,
        "run_id": run_id,
        "task_id": task_id,
        "display_name": display_name,
        "map_index": map_index,
        "operator": operator,
        "try_number": try_number,
        "state": task_state,
        "state_css": task_css,
        "start_text": _format_full(task_start, tz),
        "end_text": end_text,
        "duration_label": format_duration(task_seconds),
        "is_running": is_running,
        "queries": query_rows,
        "legend": _ordered_legend(seen_states),
        "summary": {
            "queries": len(query_rows),
            "success": query_states.get("success", 0),
            "failed": query_states.get("failed", 0),
        },
        "query_states": dict(query_states),
        "ticks": build_run_ticks(window_start, window_end, tz),
        "focus_pct": round(focus_pct, 4),
        "show_now_line": is_running,
        "now_pct": now_pct,
        "now_chip_class": now_chip_class,
        "now_label": now_local.strftime("%H:%M:%S"),
        "timezone_name": tz_name,
        "timezone_offset": format_utc_offset(now_local),
        "generated_at": now_local.strftime("%d.%m.%Y %H:%M:%S"),
    }


# ---------------------------------------------------------------------------
# Database access
# ---------------------------------------------------------------------------


def load_runs(day_start_utc: datetime, day_end_utc: datetime) -> list[Any]:
    """Load DAG runs started in [day_start_utc, day_end_utc)."""
    session = Session()
    try:
        start = _to_utc(day_start_utc)
        end = _to_utc(day_end_utc)
        if start is None or end is None:
            return []
        runs = (
            session.query(DagRun)
            .filter(
                DagRun.start_date.isnot(None),
                DagRun.start_date >= start,
                DagRun.start_date < end,
            )
            .order_by(DagRun.start_date.asc(), DagRun.dag_id.asc(), DagRun.run_id.asc())
            .all()
        )
        return list(runs)
    finally:
        session.close()


def load_run_with_tasks(dag_id: str, run_id: str) -> tuple[Any | None, list[Any]]:
    """Load one DAG run and all of its task instances."""
    session = Session()
    try:
        run = (
            session.query(DagRun)
            .filter(DagRun.dag_id == dag_id, DagRun.run_id == run_id)
            .one_or_none()
        )
        if run is None:
            return None, []
        task_instances = (
            session.query(TaskInstance)
            .filter(TaskInstance.dag_id == dag_id, TaskInstance.run_id == run_id)
            .order_by(
                TaskInstance.start_date.asc(),
                TaskInstance.task_id.asc(),
                TaskInstance.map_index.asc(),
            )
            .all()
        )
        return run, list(task_instances)
    finally:
        session.close()


IQUERY_TABLE = "iquery"


def load_iquery_ids() -> list[str]:
    """List the queryids stored in the iquery table (read-only)."""
    session = Session()
    try:
        rows = session.execute(sa_text(f"SELECT queryid FROM {IQUERY_TABLE} ORDER BY queryid")).all()
        return [row[0] for row in rows]
    finally:
        session.close()


def load_query_profile(queryid: str) -> str | None:
    """Read the Impala query profile text from the iquery table (read-only)."""
    session = Session()
    try:
        row = session.execute(
            sa_text(f"SELECT queryprofile FROM {IQUERY_TABLE} WHERE queryid = :queryid"),
            {"queryid": queryid},
        ).first()
        return row[0] if row else None
    finally:
        session.close()


def load_task_instance(dag_id: str, run_id: str, task_id: str, map_index: int) -> Any | None:
    """Load one task instance of a run (map_index -1 for non-mapped tasks)."""
    session = Session()
    try:
        return (
            session.query(TaskInstance)
            .filter(
                TaskInstance.dag_id == dag_id,
                TaskInstance.run_id == run_id,
                TaskInstance.task_id == task_id,
                TaskInstance.map_index == map_index,
            )
            .one_or_none()
        )
    finally:
        session.close()


# ---------------------------------------------------------------------------
# Flask blueprint / views
# ---------------------------------------------------------------------------

gantt_blueprint = Blueprint(
    "gantt",
    __name__,
    template_folder="assets/templates",
    static_folder="assets/static",
    static_url_path="/gantt/assets",
)


def _appbuilder():
    """FAB appbuilder object; Airflow layout templates expect it in the context."""
    return getattr(current_app, "appbuilder", None) or current_app.extensions.get("appbuilder")


@gantt_blueprint.route("/gantt/")
@has_access_view()
def gantt_view():
    now_utc = pendulum.now("UTC")
    tz = get_airflow_timezone()
    today = now_utc.astimezone(tz).date()
    selected_date, date_error = resolve_selected_date(request.args.get("date"), today)
    load_error: str | None = None
    try:
        day_start_utc, day_end_utc = day_bounds_utc(selected_date, tz)
        runs = load_runs(day_start_utc, day_end_utc)
    except Exception:
        log.exception("Gantt plugin: failed to load DAG runs from the Airflow DB")
        runs = []
        load_error = "Не удалось загрузить данные из базы Airflow. Подробности — в логе веб-сервера."

    errors = [message for message in (date_error, load_error) if message]
    context = build_view_model(
        selected_date=selected_date,
        runs=runs,
        now=now_utc,
        tz=tz,
        today=today,
        error=" ".join(errors) if errors else None,
    )
    context["appbuilder"] = _appbuilder()
    return render_template("gantt_plugin.html", **context)


@gantt_blueprint.route("/gantt/run/")
@has_access_view()
def run_detail():
    dag_id = (request.args.get("dag_id") or "").strip()
    run_id = (request.args.get("run_id") or "").strip()
    if not dag_id or not run_id:
        abort(404, description="Не указан DAG-ран (нужны параметры dag_id и run_id).")

    now_utc = pendulum.now("UTC")
    tz = get_airflow_timezone()
    try:
        run, task_instances = load_run_with_tasks(dag_id, run_id)
    except Exception:
        log.exception("Gantt plugin: failed to load DAG run %s / %s from the Airflow DB", dag_id, run_id)
        abort(503, description="Не удалось загрузить DAG-ран из базы Airflow.")
        raise  # pragma: no cover - abort always raises

    if run is None:
        abort(404, description=f"Запуск «{run_id}» DAG «{dag_id}» не найден.")
    if _to_utc(getattr(run, "start_date", None)) is None:
        abort(404, description="У выбранного запуска ещё нет времени старта — он пока не отображается на диаграмме.")

    today = now_utc.astimezone(tz).date()
    run_local_day = _to_utc(getattr(run, "start_date", None)).astimezone(tz).date()
    back_date = run_local_day
    raw_date = request.args.get("date")
    if raw_date:
        parsed, date_error = resolve_selected_date(raw_date, today)
        if date_error is None:
            back_date = parsed

    context = build_run_detail(run, task_instances, now=now_utc, tz=tz)
    context.update(
        {
            "back_date_iso": back_date.isoformat(),
            "back_date_label": format_date_ru(back_date),
            "back_url": url_for("gantt.gantt_view", date=back_date.isoformat()),
            "back_is_today": back_date == today,
            "today_iso": today.isoformat(),
            "appbuilder": _appbuilder(),
        }
    )
    return render_template("gantt_run.html", **context)


@gantt_blueprint.route("/gantt/task/")
@has_access_view()
def task_detail():
    dag_id = (request.args.get("dag_id") or "").strip()
    run_id = (request.args.get("run_id") or "").strip()
    task_id = (request.args.get("task_id") or "").strip()
    if not dag_id or not run_id or not task_id:
        abort(404, description="Не указана задача (нужны параметры dag_id, run_id и task_id).")

    map_index = -1
    raw_map_index = request.args.get("map_index")
    if raw_map_index not in (None, ""):
        try:
            map_index = int(raw_map_index)
        except ValueError:
            abort(404, description="Некорректный параметр map_index.")
        if map_index < -1:
            abort(404, description="Некорректный параметр map_index.")

    now_utc = pendulum.now("UTC")
    tz = get_airflow_timezone()
    try:
        ti = load_task_instance(dag_id, run_id, task_id, map_index)
    except Exception:
        log.exception(
            "Gantt plugin: failed to load task %s of %s / %s from the Airflow DB", task_id, dag_id, run_id
        )
        abort(503, description="Не удалось загрузить задачу из базы Airflow.")
        raise  # pragma: no cover - abort always raises

    if ti is None:
        abort(404, description=f"Задача «{task_id}» запуска «{run_id}» DAG «{dag_id}» не найдена.")
    task_start = _to_utc(getattr(ti, "start_date", None))
    if task_start is None:
        abort(404, description="У выбранной задачи ещё нет времени старта — она пока не отображается на диаграмме.")

    log_missing = False
    queries: list[dict[str, Any]] = []
    try:
        with open(task_log_path(ti), encoding="utf-8", errors="replace") as log_file:
            queries = parse_sql_log(log_file.read())
    except OSError:
        log_missing = True
    except Exception:
        log.exception("Gantt plugin: failed to read the task log of %s / %s / %s", dag_id, run_id, task_id)
        log_missing = True

    today = now_utc.astimezone(tz).date()
    back_date = task_start.astimezone(tz).date()
    raw_date = request.args.get("date")
    if raw_date:
        parsed, date_error = resolve_selected_date(raw_date, today)
        if date_error is None:
            back_date = parsed

    context = build_task_sql_detail(ti, queries, now=now_utc, tz=tz)
    context.update(
        {
            "back_date_iso": back_date.isoformat(),
            "back_date_label": format_date_ru(back_date),
            "back_url": url_for("gantt.run_detail", dag_id=dag_id, run_id=run_id, date=back_date.isoformat()),
            "log_missing": log_missing,
            "appbuilder": _appbuilder(),
        }
    )
    return render_template("gantt_task.html", **context)


@gantt_blueprint.route("/gantt/query/")
@has_access_view()
def query_graph():
    """Legacy URL: keep old bookmarks working."""
    return redirect(url_for("gantt.impala_graph", **request.args.to_dict()))


@gantt_blueprint.route("/gantt/impala/")
@has_access_view()
def impala_graph():
    queryid = (request.args.get("queryid") or "").strip()
    if not queryid:
        load_error: str | None = None
        profiles: list[str] = []
        try:
            profiles = load_iquery_ids()
        except Exception:
            log.exception("Gantt plugin: failed to list iquery profiles")
            load_error = "Не удалось загрузить список профилей из таблицы iquery."
        return render_template(
            "gantt_impala.html",
            profiles=profiles,
            load_error=load_error,
            form_action=url_for("gantt.impala_graph"),
            appbuilder=_appbuilder(),
        )

    try:
        profile_text = load_query_profile(queryid)
    except Exception:
        log.exception("Gantt plugin: failed to load the query profile %s from iquery", queryid)
        abort(503, description="Не удалось загрузить профиль запроса из таблицы iquery.")
        raise  # pragma: no cover - abort always raises
    if not profile_text:
        abort(404, description=f"Профиль запроса «{queryid}» не найден в таблице iquery.")

    try:
        from .impala import build_document_payload, parse_profile_text, render_html
    except ImportError:
        log.exception("Gantt plugin: impala subpackage is missing inside the plugin package")
        abort(503, description="Подпакет gantt_plugin.impala не установлен вместе с плагином.")
        raise  # pragma: no cover - abort always raises

    try:
        document = parse_profile_text(profile_text, f"iquery:{queryid}")
        payload = build_document_payload(document, source_name=f"iquery:{queryid}")
        html_text = render_html(payload, title=f"Impala query graph — {queryid}")
    except Exception:
        log.exception("Gantt plugin: failed to render the Impala profile graph for %s", queryid)
        abort(503, description="Не удалось разобрать профиль запроса.")
        raise  # pragma: no cover - abort always raises

    dag_id = (request.args.get("dag_id") or "").strip()
    run_id = (request.args.get("run_id") or "").strip()
    task_id = (request.args.get("task_id") or "").strip()
    if dag_id and run_id and task_id:
        back_url = url_for(
            "gantt.task_detail",
            dag_id=dag_id,
            run_id=run_id,
            task_id=task_id,
            map_index=request.args.get("map_index") or None,
            date=request.args.get("date") or None,
        )
        back_label = "К SQL-запросам задачи"
    else:
        back_url = url_for("gantt.gantt_view")
        back_label = "К ленте DAG-ранов"
    # Top bar with a queryid form: the body is a flex column, so an extra
    # flex-none row above the viewer's own top bar keeps the layout intact.
    form_action = url_for("gantt.impala_graph")
    top_bar = (
        '<div style="flex:0 0 auto;display:flex;flex-wrap:wrap;align-items:center;gap:8px 14px;'
        "padding:8px 16px;background:#f8fafc;border-bottom:1px solid #cbd5e1;"
        "font:12px/1.4 -apple-system,'Segoe UI',Roboto,Arial,sans-serif;color:#334155;\">"
        f'<form method="get" action="{escape(form_action)}" style="display:flex;align-items:center;gap:8px;margin:0;">'
        '<label for="gantt-queryid-input" style="font-weight:650;color:#1e3a5f;">queryid</label>'
        f'<input id="gantt-queryid-input" name="queryid" type="text" value="{escape(queryid)}" '
        'spellcheck="false" autocomplete="off" placeholder="xxxxxxxxxxxxxxxx:yyyyyyyyyyyyyyyy" '
        'style="width:340px;max-width:60vw;padding:5px 9px;border:1px solid #cbd5e1;border-radius:7px;'
        'font:12px ui-monospace,Consolas,monospace;color:#0f172a;background:#ffffff;">'
        '<button type="submit" style="padding:5px 12px;border:1px solid #1d4ed8;border-radius:7px;'
        'background:#2563eb;color:#ffffff;font-weight:650;cursor:pointer;">Построить граф</button>'
        "</form>"
        f'<a href="{escape(back_url)}" style="color:#1d4ed8;font-weight:650;text-decoration:none;">'
        f"&#8592; {escape(back_label)}</a>"
        "</div>"
    )
    html_text = html_text.replace("<body>", "<body>\n" + top_bar, 1)
    # Standalone page: suppress the browser's /favicon.ico request (404 in Airflow).
    html_text = html_text.replace("<head>", '<head>\n<link rel="icon" href="data:,">', 1)
    return Response(html_text, mimetype="text/html")


class GanttPlugin(AirflowPlugin):
    name = "gantt_chart"
    flask_blueprints = [gantt_blueprint]
    appbuilder_menu_items = [
        {
            "name": "Gantt",
            "href": "/gantt/",
            "icon": "fa-bar-chart",
            "label": "Gantt",
            "category": "Browse",
            "category_icon": "fa-list",
        }
    ]
