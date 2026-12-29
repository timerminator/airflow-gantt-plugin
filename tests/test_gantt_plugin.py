"""Unit tests for the Gantt Airflow plugin.

They do not need a database: DagRun / TaskInstance rows are replaced with
SimpleNamespace doubles. Run them inside the Airflow container:

    docker compose exec -T airflow-scheduler python -m unittest discover -s tests -v
"""

from __future__ import annotations

import io
import json
import sys
import unittest
from contextlib import redirect_stdout
from datetime import date, datetime, timedelta, timezone
from enum import Enum
from pathlib import Path
from types import SimpleNamespace

import pendulum

PLUGINS_DIR = Path(__file__).resolve().parents[1] / "plugins"
if str(PLUGINS_DIR) not in sys.path:
    sys.path.insert(0, str(PLUGINS_DIR))

import gantt_plugin as gp  # noqa: E402

UTC = timezone.utc
YEKATERINBURG = pendulum.timezone("Asia/Yekaterinburg")
NEW_YORK = pendulum.timezone("America/New_York")

DAY = date(2026, 12, 26)
NOW = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)  # 17:00 in Yekaterinburg


class RunState(Enum):
    """Mimics Airflow's string enums that expose .value."""

    SUCCESS = "success"
    RUNNING = "running"
    FAILED = "failed"
    QUEUED = "queued"
    UPSTREAM_FAILED = "upstream_failed"
    SKIPPED = "skipped"


class RunType(Enum):
    MANUAL = "manual"
    SCHEDULED = "scheduled"


def utc(year, month, day, hour=0, minute=0, second=0, microsecond=0):
    return datetime(year, month, day, hour, minute, second, microsecond, tzinfo=UTC)


def ti(
    dag_id,
    run_id,
    task_id,
    state,
    start,
    end=None,
    *,
    map_index=-1,
    operator="BashOperator",
    try_number=1,
):
    return SimpleNamespace(
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        state=state,
        start_date=start,
        end_date=end,
        map_index=map_index,
        operator=operator,
        try_number=try_number,
    )


def run(
    dag_id,
    run_id,
    state,
    start,
    end=None,
    *,
    run_type="manual",
    logical_date=None,
    execution_date=None,
):
    return SimpleNamespace(
        dag_id=dag_id,
        run_id=run_id,
        state=state,
        start_date=start,
        end_date=end,
        run_type=run_type,
        logical_date=logical_date,
        execution_date=execution_date,
    )


ETL_RUN_ID = "manual__2026-12-26T11:00:00+00:00"
ML_RUN_ID = "manual__2026-12-26T11:50:00+00:00"
OVERNIGHT_RUN_ID = "scheduled__2026-12-25T18:30:00+00:00"
FAILING_RUN_ID = "manual__2026-12-26T11:09:13+00:00"


def sample_runs():
    """A realistic mix of DAG runs started around the selected local day."""
    return [
        # Local 16:00 -> 16:03 (finished successfully).
        run(
            "gantt_demo_etl",
            ETL_RUN_ID,
            RunState.SUCCESS,
            utc(2026, 12, 26, 11, 0),
            utc(2026, 12, 26, 11, 3),
            run_type=RunType.MANUAL,
            logical_date=utc(2026, 12, 26, 11, 0),
        ),
        # Local 16:50 -> still running at "now" (17:00 local).
        run(
            "gantt_demo_ml",
            ML_RUN_ID,
            RunState.RUNNING,
            utc(2026, 12, 26, 11, 50),
            None,
            run_type=RunType.SCHEDULED,
        ),
        # Local 23:30 on Dec 25 -> 00:30 on Dec 26: starts before the day,
        # so the visible part is 00:00–00:30.
        run(
            "gantt_demo_overnight",
            OVERNIGHT_RUN_ID,
            RunState.FAILED,
            utc(2026, 12, 25, 18, 30),
            utc(2026, 12, 25, 19, 30),
            run_type=RunType.SCHEDULED,
        ),
        # Run without start_date (e.g. still queued) must be ignored.
        run("gantt_demo_queued", "manual__queued", RunState.QUEUED, None, None),
        # Degenerate run whose start is in the future relative to "now".
        run("gantt_demo_instant", "manual__instant", "running", utc(2026, 12, 26, 12, 30), None),
    ]


def etl_tasks():
    """Tasks of the finished gantt_demo_etl run (window 11:00–11:03 UTC)."""
    rid = ETL_RUN_ID
    return [
        ti("gantt_demo_etl", rid, "extract", RunState.SUCCESS, utc(2026, 12, 26, 11, 0), utc(2026, 12, 26, 11, 1)),
        ti(
            "gantt_demo_etl",
            rid,
            "load",
            RunState.SUCCESS,
            utc(2026, 12, 26, 11, 1),
            utc(2026, 12, 26, 11, 3),
            operator="PythonOperator",
            try_number=2,
        ),
        ti(
            "gantt_demo_etl",
            rid,
            "mapped_task",
            RunState.SUCCESS,
            utc(2026, 12, 26, 11, 1, 30),
            utc(2026, 12, 26, 11, 2),
            map_index=0,
            try_number=3,
        ),
        # Overruns the DAG run window by 30 seconds: clipped at 11:03:00.
        ti(
            "gantt_demo_etl",
            rid,
            "overrun",
            "SUCCESS",
            utc(2026, 12, 26, 11, 2, 55),
            utc(2026, 12, 26, 11, 3, 30),
        ),
        # Finished after the DAG run window: full row, but no bar.
        ti("gantt_demo_etl", rid, "after_run", RunState.SUCCESS, utc(2026, 12, 26, 11, 4), utc(2026, 12, 26, 11, 5)),
        # Never started: full row without a bar.
        ti("gantt_demo_etl", rid, "queued_task", RunState.QUEUED, None, None),
    ]


def ml_tasks():
    """Tasks of the still-running gantt_demo_ml run (window 11:50–12:00 UTC)."""
    rid = ML_RUN_ID
    return [
        ti("gantt_demo_ml", rid, "preprocess_users", RunState.RUNNING, utc(2026, 12, 26, 11, 50), None),
        ti("gantt_demo_ml", rid, "preprocess_events", RunState.SUCCESS, utc(2026, 12, 26, 11, 50), utc(2026, 12, 26, 11, 55)),
        ti("gantt_demo_ml", rid, "future_task", RunState.QUEUED, None, None),
    ]


def failing_tasks():
    """Tasks of gantt_demo_failing (window 11:09:13–11:10:25 UTC, 72 seconds)."""
    rid = FAILING_RUN_ID
    return [
        ti("gantt_demo_failing", rid, "prepare", RunState.SUCCESS, utc(2026, 12, 26, 11, 9, 13), utc(2026, 12, 26, 11, 9, 33)),
        ti("gantt_demo_failing", rid, "risky_check", RunState.FAILED, utc(2026, 12, 26, 11, 9, 33), utc(2026, 12, 26, 11, 10, 3)),
        # Trigger rule one_failed: runs after the failure.
        ti("gantt_demo_failing", rid, "notify_failure", RunState.SUCCESS, utc(2026, 12, 26, 11, 10, 3), utc(2026, 12, 26, 11, 10, 25)),
        # Trigger rule all_success: upstream failed, Airflow records a zero-length instant.
        ti("gantt_demo_failing", rid, "notify_success", RunState.UPSTREAM_FAILED, utc(2026, 12, 26, 11, 10, 3), utc(2026, 12, 26, 11, 10, 3)),
        # Cleanup task that never started yet.
        ti("gantt_demo_failing", rid, "cleanup", RunState.SKIPPED, None, None),
    ]


def build_day(now=NOW):
    day_start, day_end = gp.day_bounds_utc(DAY, YEKATERINBURG)
    return gp.build_gantt_data(sample_runs(), day_start=day_start, day_end=day_end, tz=YEKATERINBURG, now=now)


def by_dag(data):
    return {group.dag_id: group for group in data["runs"]}


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------


class DateParsingTests(unittest.TestCase):
    today = date(2026, 12, 26)

    def test_missing_value_means_today(self):
        self.assertEqual(gp.resolve_selected_date(None, self.today), (self.today, None))
        self.assertEqual(gp.resolve_selected_date("", self.today), (self.today, None))
        self.assertEqual(gp.resolve_selected_date("   ", self.today), (self.today, None))

    def test_valid_date(self):
        self.assertEqual(gp.resolve_selected_date("2026-12-25", self.today), (date(2026, 12, 25), None))
        self.assertEqual(gp.resolve_selected_date(" 2024-02-29 ", self.today), (date(2024, 2, 29), None))

    def test_bad_format_falls_back_to_today(self):
        for raw in ("26.12.2026", "2026-2-3", "2026-12-26T00:00", "<script>"):
            selected, error = gp.resolve_selected_date(raw, self.today)
            self.assertEqual(selected, self.today, raw)
            self.assertIsNotNone(error, raw)
            self.assertIn("Некорректный формат даты", error)

    def test_nonexistent_date_falls_back_to_today(self):
        for raw in ("2026-02-30", "2026-13-01", "2025-02-29"):
            selected, error = gp.resolve_selected_date(raw, self.today)
            self.assertEqual(selected, self.today, raw)
            self.assertIsNotNone(error, raw)
            self.assertIn("не существует", error)
            self.assertIn(raw, error)

    def test_long_input_is_truncated_in_error(self):
        raw = "x" * 200
        _selected, error = gp.resolve_selected_date(raw, self.today)
        self.assertIsNotNone(error)
        self.assertIn("...", error)
        self.assertNotIn(raw, error)


class TimezoneTests(unittest.TestCase):
    def test_day_bounds_in_yekaterinburg(self):
        start, end = gp.day_bounds_utc(DAY, YEKATERINBURG)
        self.assertEqual(start, utc(2026, 12, 25, 19, 0))
        self.assertEqual(end, utc(2026, 12, 26, 19, 0))
        self.assertEqual(end - start, timedelta(hours=24))

    def test_day_bounds_on_dst_transition(self):
        # US spring forward: 2026-03-08 is a 23-hour day in New York.
        start, end = gp.day_bounds_utc(date(2026, 3, 8), NEW_YORK)
        self.assertEqual(start, utc(2026, 3, 8, 5, 0))
        self.assertEqual(end, utc(2026, 3, 9, 4, 0))
        self.assertEqual(end - start, timedelta(hours=23))

        # US fall back: 2026-11-01 is a 25-hour day.
        start, end = gp.day_bounds_utc(date(2026, 11, 1), NEW_YORK)
        self.assertEqual(start, utc(2026, 11, 1, 4, 0))
        self.assertEqual(end, utc(2026, 11, 2, 5, 0))
        self.assertEqual(end - start, timedelta(hours=25))

    def test_day_bounds_in_utc(self):
        start, end = gp.day_bounds_utc(DAY, pendulum.timezone("UTC"))
        self.assertEqual(start, utc(2026, 12, 26, 0, 0))
        self.assertEqual(end, utc(2026, 12, 27, 0, 0))

    def test_airflow_timezone_is_configured_zone(self):
        tz = gp.get_airflow_timezone()
        self.assertIsNotNone(tz)
        self.assertIsInstance(getattr(tz, "name", str(tz)), str)

    def test_utc_offset_formatting(self):
        self.assertEqual(gp.format_utc_offset(utc(2026, 12, 26, 12, 0)), "UTC+00:00")
        self.assertEqual(gp.format_utc_offset(utc(2026, 12, 26, 12, 0).astimezone(YEKATERINBURG)), "UTC+05:00")
        self.assertEqual(gp.format_utc_offset(utc(2026, 1, 15, 12, 0).astimezone(NEW_YORK)), "UTC-05:00")
        self.assertEqual(gp.format_utc_offset(utc(2026, 7, 15, 12, 0).astimezone(NEW_YORK)), "UTC-04:00")
        self.assertEqual(
            gp.format_utc_offset(utc(2026, 12, 26, 12, 0).astimezone(pendulum.timezone("Asia/Kathmandu"))),
            "UTC+05:45",
        )

    def test_russian_date_formatting(self):
        self.assertEqual(gp.format_date_ru(DAY), "26 декабря 2026")
        self.assertEqual(gp.format_date_ru(date(2026, 1, 1)), "1 января 2026")
        self.assertEqual(gp.format_date_ru(date(2026, 5, 9)), "9 мая 2026")
        self.assertEqual(gp.format_date_long_ru(DAY), "суббота, 26 декабря 2026")
        self.assertEqual(gp.format_date_long_ru(date(2026, 12, 27)), "воскресенье, 27 декабря 2026")


class DurationFormattingTests(unittest.TestCase):
    def test_none_and_invalid(self):
        self.assertEqual(gp.format_duration(None), "—")
        self.assertEqual(gp.format_duration("abc"), "—")

    def test_sub_second(self):
        self.assertEqual(gp.format_duration(0), "0 с")
        self.assertEqual(gp.format_duration(0.2), "200 мс")
        self.assertEqual(gp.format_duration(0.0004), "1 мс")
        self.assertEqual(gp.format_duration(-5), "0 с")

    def test_seconds_and_minutes(self):
        self.assertEqual(gp.format_duration(1), "1 с")
        self.assertEqual(gp.format_duration(59.9), "59 с")
        self.assertEqual(gp.format_duration(60), "1 мин")
        self.assertEqual(gp.format_duration(61), "1 мин 1 с")
        self.assertEqual(gp.format_duration(125), "2 мин 5 с")
        self.assertEqual(gp.format_duration(3599), "59 мин 59 с")

    def test_hours_and_days(self):
        self.assertEqual(gp.format_duration(3600), "1 ч")
        self.assertEqual(gp.format_duration(3660), "1 ч 1 мин")
        self.assertEqual(gp.format_duration(86399), "23 ч 59 мин")
        self.assertEqual(gp.format_duration(86400), "1 д")
        self.assertEqual(gp.format_duration(90000), "1 д 1 ч")
        self.assertEqual(gp.format_duration(2 * 86400 + 3 * 3600), "2 д 3 ч")


class StateMappingTests(unittest.TestCase):
    def test_known_states(self):
        self.assertEqual(gp.state_to_css("up_for_retry"), "up-for-retry")
        self.assertEqual(gp.state_to_css("up_for_reschedule"), "up-for-reschedule")
        self.assertEqual(gp.state_to_css("upstream_failed"), "upstream-failed")
        self.assertEqual(gp.state_to_css("success"), "success")
        self.assertEqual(gp.state_to_css("none"), "unknown")

    def test_uppercase_state_is_normalized_by_state_helper(self):
        state = gp._state(SimpleNamespace(state="UP_FOR_RETRY"))
        self.assertEqual(state, "up_for_retry")
        self.assertEqual(gp.state_to_css(state), "up-for-retry")

    def test_enum_state_uses_value(self):
        self.assertEqual(gp._state(SimpleNamespace(state=RunState.FAILED)), "failed")

    def test_missing_state_is_none(self):
        self.assertEqual(gp._state(SimpleNamespace()), "none")

    def test_unknown_state_has_neutral_css_slug(self):
        self.assertEqual(gp.state_to_css("some_new_state"), "unknown")
        self.assertEqual(gp.state_to_css(""), "unknown")


class VisibilityTests(unittest.TestCase):
    def setUp(self):
        self.day_start, self.day_end = gp.day_bounds_utc(DAY, YEKATERINBURG)

    def test_zero_length_event_at_window_start_is_kept(self):
        self.assertEqual(
            gp._visible_interval(self.day_start, self.day_start, self.day_start, self.day_end),
            (self.day_start, self.day_start, False),
        )

    def test_zero_length_event_at_window_end_is_excluded(self):
        self.assertIsNone(gp._visible_interval(self.day_end, self.day_end, self.day_start, self.day_end))

    def test_event_entirely_outside_window(self):
        self.assertIsNone(
            gp._visible_interval(
                self.day_start - timedelta(hours=2),
                self.day_start - timedelta(hours=1),
                self.day_start,
                self.day_end,
            )
        )
        self.assertIsNone(
            gp._visible_interval(
                self.day_end + timedelta(minutes=1),
                self.day_end + timedelta(minutes=2),
                self.day_start,
                self.day_end,
            )
        )

    def test_clipping_reports_clipped_flag(self):
        start, end, clipped = gp._visible_interval(
            self.day_start - timedelta(hours=1),
            self.day_start + timedelta(hours=1),
            self.day_start,
            self.day_end,
        )
        self.assertEqual((start, end), (self.day_start, self.day_start + timedelta(hours=1)))
        self.assertTrue(clipped)

        start, end, clipped = gp._visible_interval(
            self.day_end - timedelta(minutes=10),
            self.day_end + timedelta(hours=1),
            self.day_start,
            self.day_end,
        )
        self.assertEqual((start, end), (self.day_end - timedelta(minutes=10), self.day_end))
        self.assertTrue(clipped)

    def test_none_end_means_instant(self):
        start, end, clipped = gp._visible_interval(
            self.day_start + timedelta(hours=1), None, self.day_start, self.day_end
        )
        self.assertEqual(start, end)
        self.assertFalse(clipped)

    def test_bar_at_end_of_window_is_nudged_left(self):
        bar = gp._make_bar(
            start=self.day_end - timedelta(seconds=10),
            end=self.day_end - timedelta(seconds=5),
            window_start=self.day_start,
            window_end=self.day_end,
            state="success",
            tip={"title": "tiny"},
        )
        self.assertIsNotNone(bar)
        self.assertAlmostEqual(bar.width, 5 / 86400 * 100, places=4)
        # Without the nudge the 5px min-width bar would be cut by overflow: hidden.
        self.assertLessEqual(bar.left, 100.0 - gp.MIN_BAR_SIDE_PCT + 1e-6)
        self.assertFalse(bar.is_instant)

    def test_zero_length_bar_is_marked_instant(self):
        bar = gp._make_bar(
            start=self.day_start + timedelta(hours=5),
            end=self.day_start + timedelta(hours=5),
            window_start=self.day_start,
            window_end=self.day_end,
            state="success",
            tip={"title": "instant"},
        )
        self.assertIsNotNone(bar)
        self.assertEqual(bar.width, 0.0)
        self.assertTrue(bar.is_instant)


# ---------------------------------------------------------------------------
# Day chart: one compact lane per DAG run (no task rows here)
# ---------------------------------------------------------------------------


class BuildGanttDataTests(unittest.TestCase):
    def setUp(self):
        self.data = build_day()
        self.runs = self.data["runs"]
        self.by_dag = by_dag(self.data)

    def test_runs_are_sorted_by_start_and_missing_start_is_ignored(self):
        self.assertEqual(
            [group.dag_id for group in self.runs],
            ["gantt_demo_overnight", "gantt_demo_etl", "gantt_demo_ml", "gantt_demo_instant"],
        )
        self.assertNotIn("gantt_demo_queued", self.by_dag)
        self.assertEqual(self.data["run_groups"], self.runs)

    def test_runs_do_not_contain_task_rows(self):
        for group in self.runs:
            self.assertFalse(hasattr(group, "tasks"))
        self.assertNotIn("task_states", self.data)

    def test_summary(self):
        self.assertEqual(self.data["summary"], {"runs": 4, "dags": 4, "active": 2, "failed_runs": 1})

    def test_run_states_and_legend_order(self):
        self.assertEqual(self.data["run_states"], {"failed": 1, "success": 1, "running": 2})
        self.assertEqual([item["state"] for item in self.data["legend"]], ["running", "success", "failed"])
        self.assertEqual([item["state_css"] for item in self.data["legend"]], ["running", "success", "failed"])

    def test_finished_run_bar_and_compact_range_label(self):
        etl = self.by_dag["gantt_demo_etl"]
        self.assertEqual(etl.run_type, "manual")
        self.assertEqual(etl.state, "success")
        # 16:00–16:03 local => 16h / 24h from local midnight, 3 min wide.
        self.assertAlmostEqual(etl.bar.left, 16 / 24 * 100, places=4)
        self.assertAlmostEqual(etl.bar.width, 3 / 1440 * 100, places=4)
        self.assertEqual(etl.bar.label, "3 мин")
        self.assertEqual(etl.duration_label, "3 мин")
        self.assertEqual(etl.range_label, "16:00 – 16:03")
        self.assertEqual(etl.bar.state_css, "success")
        self.assertFalse(etl.bar.is_instant)
        tip = etl.bar.tip
        self.assertEqual(tip["title"], "gantt_demo_etl")
        self.assertEqual(tip["subtitle"], ETL_RUN_ID)
        self.assertEqual(tip["state"], "success")
        self.assertEqual(tip["color"], "#16a34a")
        rows = dict(tip["rows"])
        self.assertEqual(rows["Тип запуска"], "manual")
        self.assertEqual(rows["Статус"], "success")
        self.assertEqual(rows["Старт"], "26.12.2026 16:00:00")
        self.assertEqual(rows["Окончание"], "26.12.2026 16:03:00")
        self.assertEqual(rows["Логическая дата"], "26.12.2026 16:00:00")
        self.assertEqual(rows["Длительность"], "3 мин")
        self.assertNotIn("Задач", rows)
        self.assertNotIn("В окне дня", rows)

    def test_running_run_uses_now_as_end(self):
        ml = self.by_dag["gantt_demo_ml"]
        self.assertEqual(ml.state, "running")
        self.assertEqual(ml.run_type, "scheduled")
        self.assertEqual(ml.range_label, "16:50 → сейчас")
        self.assertEqual(ml.duration_label, "10 мин")
        self.assertAlmostEqual(ml.bar.left, (16 * 60 + 50) / 1440 * 100, places=4)
        self.assertAlmostEqual(ml.bar.width, 10 / 1440 * 100, places=4)
        rows = dict(ml.bar.tip["rows"])
        self.assertEqual(rows["Окончание"], "выполняется")
        self.assertEqual(rows["Длительность"], "10 мин")
        self.assertNotIn("В окне дня", rows)

    def test_overnight_run_is_clipped_at_day_start_with_date_prefix(self):
        overnight = self.by_dag["gantt_demo_overnight"]
        self.assertEqual(overnight.run_type, "scheduled")
        self.assertEqual(overnight.state, "failed")
        self.assertEqual(overnight.bar.left, 0.0)
        self.assertAlmostEqual(overnight.bar.width, 30 / 1440 * 100, places=4)
        self.assertEqual(overnight.range_label, "25.12 23:30 – 00:30")
        self.assertEqual(overnight.duration_label, "1 ч")
        rows = dict(overnight.bar.tip["rows"])
        self.assertEqual(rows["Старт"], "25.12.2026 23:30:00")
        self.assertEqual(rows["Окончание"], "26.12.2026 00:30:00")
        self.assertEqual(rows["В окне дня"], "полоса обрезана по границам суток")
        self.assertEqual(overnight.bar.tip["color"], "#dc2626")

    def test_degenerate_run_becomes_instant_zero_duration_bar(self):
        instant = self.by_dag["gantt_demo_instant"]
        self.assertEqual(instant.duration_label, "0 с")
        self.assertEqual(instant.range_label, "17:30 → сейчас")
        self.assertTrue(instant.bar.is_instant)
        self.assertEqual(instant.bar.width, 0.0)
        self.assertAlmostEqual(instant.bar.left, (17 * 60 + 30) / 1440 * 100, places=4)

    def test_focus_is_centered_on_run_bars(self):
        bars = [group.bar for group in self.runs if group.bar is not None]
        expected = round((min(b.left for b in bars) + max(b.left + b.width for b in bars)) / 2, 4)
        self.assertAlmostEqual(self.data["focus_pct"], expected, places=3)

    def test_tips_are_json_serializable_and_html_free(self):
        for group in self.runs:
            for payload in (group.tip, group.bar.tip):
                raw = json.dumps(payload, ensure_ascii=False)
                self.assertNotIn("<", raw)
                self.assertEqual(json.loads(raw), payload)
                self.assertIsInstance(payload["title"], str)
                self.assertIsInstance(payload["rows"], list)

    def test_empty_input(self):
        day_start, day_end = gp.day_bounds_utc(DAY, YEKATERINBURG)
        data = gp.build_gantt_data([], day_start=day_start, day_end=day_end, tz=YEKATERINBURG, now=NOW)
        self.assertEqual(data["runs"], [])
        self.assertEqual(data["legend"], [])
        self.assertEqual(data["summary"], {"runs": 0, "dags": 0, "active": 0, "failed_runs": 0})
        self.assertEqual(data["focus_pct"], 50.0)
        self.assertEqual(data["run_states"], {})

    def test_invalid_bounds_raise(self):
        day_start, day_end = gp.day_bounds_utc(DAY, YEKATERINBURG)
        with self.assertRaises(ValueError):
            gp.build_gantt_data([], day_start=day_end, day_end=day_start, tz=YEKATERINBURG, now=NOW)
        with self.assertRaises(ValueError):
            gp.build_gantt_data([], day_start=day_start, day_end=day_end, tz=YEKATERINBURG, now=None)


class TicksTests(unittest.TestCase):
    def test_day_ticks_cover_24_hours(self):
        ticks = gp.build_ticks()
        self.assertEqual(len(ticks), 13)
        self.assertEqual([t["label"] for t in ticks[:3]], ["00:00", "02:00", "04:00"])
        self.assertEqual(ticks[-2]["label"], "22:00")
        self.assertEqual(ticks[-1], {"left": 100.0, "label": "24:00", "edge": "end"})
        self.assertEqual(ticks[0]["edge"], "start")
        self.assertEqual(ticks[1]["edge"], "")
        self.assertAlmostEqual(ticks[6]["left"], 50.0)

    def test_run_ticks_for_a_short_window(self):
        # 11:00–11:03 UTC = 16:00–16:03 local.
        ticks = gp.build_run_ticks(utc(2026, 12, 26, 11, 0), utc(2026, 12, 26, 11, 3), YEKATERINBURG)
        self.assertEqual(len(ticks), 5)
        self.assertEqual(
            [t["label"] for t in ticks],
            ["16:00:00", "16:00:45", "16:01:30", "16:02:15", "16:03:00"],
        )
        self.assertEqual([t["left"] for t in ticks], [0.0, 25.0, 50.0, 75.0, 100.0])
        self.assertEqual(ticks[0]["edge"], "start")
        self.assertEqual(ticks[-1]["edge"], "end")
        self.assertEqual(ticks[2]["edge"], "")

    def test_run_ticks_crossing_midnight_include_dates(self):
        # 18:50–19:10 UTC = 23:50–00:10 local (crosses local midnight).
        ticks = gp.build_run_ticks(utc(2026, 12, 25, 18, 50), utc(2026, 12, 25, 19, 10), YEKATERINBURG)
        self.assertEqual(
            [t["label"] for t in ticks],
            ["25.12 23:50", "25.12 23:55", "26.12 00:00", "26.12 00:05", "26.12 00:10"],
        )

    def test_run_ticks_for_long_window_use_dates(self):
        ticks = gp.build_run_ticks(utc(2026, 12, 26, 0, 0), utc(2026, 12, 28, 0, 0), YEKATERINBURG, intervals=2)
        self.assertEqual([t["label"] for t in ticks], ["26.12 05:00", "27.12 05:00", "28.12 05:00"])

    def test_run_ticks_validation(self):
        with self.assertRaises(ValueError):
            gp.build_run_ticks(utc(2026, 12, 26, 11, 0), utc(2026, 12, 26, 11, 0), YEKATERINBURG)
        with self.assertRaises(ValueError):
            gp.build_run_ticks(utc(2026, 12, 26, 11, 0), utc(2026, 12, 26, 11, 3), YEKATERINBURG, intervals=0)


# ---------------------------------------------------------------------------
# Run detail page: Gantt chart of the run's tasks
# ---------------------------------------------------------------------------


class BuildRunDetailTests(unittest.TestCase):
    def detail(self, sample_run, tasks, now=NOW):
        return gp.build_run_detail(sample_run, tasks, tz=YEKATERINBURG, now=now)

    def test_finished_run_overview(self):
        etl = sample_runs()[0]
        ctx = self.detail(etl, etl_tasks())
        self.assertEqual(ctx["dag_id"], "gantt_demo_etl")
        self.assertEqual(ctx["run_id"], ETL_RUN_ID)
        self.assertEqual(ctx["state"], "success")
        self.assertEqual(ctx["state_css"], "success")
        self.assertEqual(ctx["run_type"], "manual")
        self.assertEqual(ctx["start_text"], "26.12.2026 16:00:00")
        self.assertEqual(ctx["end_text"], "26.12.2026 16:03:00")
        self.assertEqual(ctx["range_full"], "26.12.2026 16:00:00 – 26.12.2026 16:03:00")
        self.assertEqual(ctx["duration_label"], "3 мин")
        self.assertEqual(ctx["logical_date_text"], "26.12.2026 16:00:00")
        self.assertFalse(ctx["is_running"])
        self.assertFalse(ctx["show_now_line"])
        self.assertEqual(ctx["now_pct"], 0.0)
        self.assertEqual(ctx["now_chip_class"], "")
        self.assertEqual(ctx["timezone_name"], "Asia/Yekaterinburg")
        self.assertEqual(ctx["timezone_offset"], "UTC+05:00")
        self.assertEqual(ctx["task_states"], {"success": 5, "queued": 1})
        self.assertEqual(ctx["summary"], {"tasks": 6, "success": 5, "running": 0, "failed": 0})
        self.assertEqual(
            [item["state"] for item in ctx["legend"]],
            ["success", "queued"],
        )
        # Window is the run itself: 11:00–11:03 UTC = 16:00–16:03 local.
        self.assertEqual(
            [t["label"] for t in ctx["ticks"]],
            ["16:00:00", "16:00:45", "16:01:30", "16:02:15", "16:03:00"],
        )

    def test_tasks_are_sorted_and_never_started_tasks_are_kept_without_bar(self):
        ctx = self.detail(sample_runs()[0], etl_tasks())
        names = [t.task_id for t in ctx["tasks"]]
        self.assertEqual(names, ["extract", "load", "mapped_task", "overrun", "after_run", "queued_task"])

        queued = ctx["tasks"][-1]
        self.assertEqual(queued.state, "queued")
        self.assertEqual(queued.state_css, "queued")
        self.assertFalse(queued.started)
        self.assertIsNone(queued.bar)
        self.assertIsNone(queued.tip)
        self.assertEqual(queued.duration_label, "—")

        after_run = {t.task_id: t for t in ctx["tasks"]}["after_run"]
        self.assertTrue(after_run.started)
        self.assertIsNone(after_run.bar)
        self.assertEqual(after_run.duration_label, "1 мин")

    def test_task_bars_are_positioned_inside_the_run_window(self):
        ctx = self.detail(sample_runs()[0], etl_tasks())
        tasks = {t.task_id: t for t in ctx["tasks"]}
        # extract: 11:00–11:01 => 0%..33.3333% of the 180-second window.
        extract = tasks["extract"]
        self.assertAlmostEqual(extract.bar.left, 0.0, places=4)
        self.assertAlmostEqual(extract.bar.width, 60 / 180 * 100, places=4)
        self.assertEqual(extract.bar.label, "1 мин")
        self.assertEqual(extract.duration_label, "1 мин")
        self.assertFalse(extract.bar.is_instant)
        tip = extract.bar.tip
        self.assertEqual(tip["title"], "extract")
        self.assertEqual(tip["subtitle"], f"gantt_demo_etl / {ETL_RUN_ID}")
        self.assertEqual(tip["state"], "success")
        self.assertEqual(tip["color"], "#16a34a")
        rows = dict(tip["rows"])
        self.assertEqual(rows["Оператор"], "BashOperator")
        self.assertEqual(rows["Статус"], "success")
        self.assertEqual(rows["Попытка"], "1")
        self.assertEqual(rows["Старт"], "26.12.2026 16:00:00")
        self.assertEqual(rows["Окончание"], "26.12.2026 16:01:00")
        self.assertNotIn("В окне запуска", rows)

        # load: 11:01–11:03, operator/try_number come from the TaskInstance.
        load = tasks["load"]
        self.assertAlmostEqual(load.bar.left, 60 / 180 * 100, places=4)
        self.assertAlmostEqual(load.bar.width, 120 / 180 * 100, places=4)
        self.assertEqual(load.operator, "PythonOperator")
        self.assertEqual(dict(load.bar.tip["rows"])["Попытка"], "2")
        self.assertEqual(load.bar.label, "2 мин")

    def test_mapped_task_display_name(self):
        ctx = self.detail(sample_runs()[0], etl_tasks())
        mapped = {t.task_id: t for t in ctx["tasks"]}["mapped_task"]
        self.assertEqual(mapped.display_name, "mapped_task [0]")
        self.assertEqual(mapped.map_index, 0)
        self.assertEqual(mapped.duration_label, "30 с")
        self.assertEqual(dict(mapped.bar.tip["rows"])["Попытка"], "3")
        self.assertAlmostEqual(mapped.bar.left, 90 / 180 * 100, places=4)
        self.assertAlmostEqual(mapped.bar.width, 30 / 180 * 100, places=4)

    def test_task_overrunning_the_run_is_clipped_and_has_full_duration(self):
        ctx = self.detail(sample_runs()[0], etl_tasks())
        overrun = {t.task_id: t for t in ctx["tasks"]}["overrun"]
        self.assertEqual(overrun.state, "success")
        self.assertEqual(overrun.duration_label, "35 с")
        self.assertAlmostEqual(overrun.bar.left, 175 / 180 * 100, places=4)
        self.assertAlmostEqual(overrun.bar.width, 5 / 180 * 100, places=4)
        rows = dict(overrun.bar.tip["rows"])
        self.assertEqual(rows["Старт"], "26.12.2026 16:02:55")
        self.assertEqual(rows["Окончание"], "26.12.2026 16:03:30")
        self.assertEqual(rows["Длительность"], "35 с")
        self.assertEqual(rows["В окне запуска"], "полоса обрезана по границам запуска")

    def test_focus_is_centered_on_task_bars(self):
        ctx = self.detail(sample_runs()[0], etl_tasks())
        bars = [t.bar for t in ctx["tasks"] if t.bar is not None]
        expected = round((min(b.left for b in bars) + max(b.left + b.width for b in bars)) / 2, 4)
        self.assertAlmostEqual(ctx["focus_pct"], expected, places=3)

    def test_running_run_detail_has_now_marker_and_running_task(self):
        ml = sample_runs()[1]
        ctx = self.detail(ml, ml_tasks())
        self.assertTrue(ctx["is_running"])
        self.assertEqual(ctx["end_text"], "выполняется")
        self.assertEqual(ctx["range_full"], "26.12.2026 16:50:00 → сейчас")
        self.assertEqual(ctx["duration_label"], "10 мин")
        self.assertTrue(ctx["show_now_line"])
        self.assertEqual(ctx["now_pct"], 100.0)
        self.assertEqual(ctx["now_chip_class"], "is-end")
        self.assertEqual(ctx["now_label"], "17:00:00")
        self.assertEqual(ctx["summary"], {"tasks": 3, "success": 1, "running": 1, "failed": 0})
        self.assertEqual([item["state"] for item in ctx["legend"]], ["running", "success", "queued"])
        self.assertEqual(
            [t["label"] for t in ctx["ticks"]],
            ["16:50:00", "16:52:30", "16:55:00", "16:57:30", "17:00:00"],
        )

        tasks = {t.task_id: t for t in ctx["tasks"]}
        users = tasks["preprocess_users"]
        self.assertTrue(users.started)
        self.assertEqual(users.state, "running")
        self.assertEqual(users.duration_label, "10 мин")
        self.assertAlmostEqual(users.bar.left, 0.0, places=4)
        self.assertAlmostEqual(users.bar.width, 100.0, places=4)
        rows = dict(users.bar.tip["rows"])
        self.assertEqual(rows["Окончание"], "выполняется")
        self.assertEqual(rows["Длительность"], "10 мин")

        events = tasks["preprocess_events"]
        self.assertAlmostEqual(events.bar.left, 0.0, places=4)
        self.assertAlmostEqual(events.bar.width, 50.0, places=4)
        self.assertEqual(events.duration_label, "5 мин")

        future = tasks["future_task"]
        self.assertFalse(future.started)
        self.assertIsNone(future.bar)

    def test_failed_run_with_instant_upstream_failed_task(self):
        failing = run(
            "gantt_demo_failing",
            FAILING_RUN_ID,
            RunState.FAILED,
            utc(2026, 12, 26, 11, 9, 13),
            utc(2026, 12, 26, 11, 10, 25),
        )
        ctx = self.detail(failing, failing_tasks())
        self.assertEqual(ctx["state"], "failed")
        self.assertEqual(ctx["duration_label"], "1 мин 12 с")
        self.assertEqual(ctx["summary"], {"tasks": 5, "success": 2, "running": 0, "failed": 1})
        self.assertEqual(ctx["task_states"], {"success": 2, "failed": 1, "upstream_failed": 1, "skipped": 1})
        self.assertEqual(
            [item["state"] for item in ctx["legend"]],
            ["success", "failed", "skipped", "upstream_failed"],
        )
        self.assertEqual(
            [t["label"] for t in ctx["ticks"]],
            ["16:09:13", "16:09:31", "16:09:49", "16:10:07", "16:10:25"],
        )

        names = [t.task_id for t in ctx["tasks"]]
        self.assertEqual(names, ["prepare", "risky_check", "notify_failure", "notify_success", "cleanup"])
        tasks = {t.task_id: t for t in ctx["tasks"]}

        prepare = tasks["prepare"]
        self.assertAlmostEqual(prepare.bar.left, 0.0, places=4)
        self.assertAlmostEqual(prepare.bar.width, 20 / 72 * 100, places=4)

        risky = tasks["risky_check"]
        self.assertEqual(risky.state, "failed")
        self.assertEqual(risky.bar.tip["color"], "#dc2626")
        self.assertAlmostEqual(risky.bar.left, 20 / 72 * 100, places=4)
        self.assertAlmostEqual(risky.bar.width, 30 / 72 * 100, places=4)

        notify_failure = tasks["notify_failure"]
        self.assertEqual(notify_failure.state, "success")
        self.assertAlmostEqual(notify_failure.bar.left, 50 / 72 * 100, places=4)
        self.assertAlmostEqual(notify_failure.bar.width, 22 / 72 * 100, places=4)
        self.assertEqual(notify_failure.duration_label, "22 с")

        instant = tasks["notify_success"]
        self.assertEqual(instant.state, "upstream_failed")
        self.assertEqual(instant.state_css, "upstream-failed")
        self.assertTrue(instant.started)
        self.assertTrue(instant.bar.is_instant)
        self.assertEqual(instant.bar.width, 0.0)
        self.assertEqual(instant.duration_label, "0 с")
        self.assertAlmostEqual(instant.bar.left, 50 / 72 * 100, places=4)
        self.assertEqual(instant.bar.tip["color"], "#c2410c")

        cleanup = tasks["cleanup"]
        self.assertFalse(cleanup.started)
        self.assertIsNone(cleanup.bar)
        self.assertEqual(cleanup.state, "skipped")

    def test_zero_length_run_gets_a_positive_window(self):
        zero_run = run("gantt_demo_zero", "manual__zero", "success", utc(2026, 12, 26, 11, 0), utc(2026, 12, 26, 11, 0))
        task = ti("gantt_demo_zero", "manual__zero", "only_task", "success", utc(2026, 12, 26, 11, 0), utc(2026, 12, 26, 11, 0))
        ctx = self.detail(zero_run, [task])
        self.assertEqual(ctx["duration_label"], "0 с")
        self.assertEqual([t["label"] for t in ctx["ticks"]], ["16:00:00", "16:00:00", "16:00:00", "16:00:00", "16:00:01"])
        only = ctx["tasks"][0]
        self.assertTrue(only.bar.is_instant)
        self.assertEqual(only.bar.left, 0.0)
        self.assertEqual(only.bar.width, 0.0)

    def test_no_tasks(self):
        ctx = self.detail(sample_runs()[0], [])
        self.assertEqual(ctx["tasks"], [])
        self.assertEqual(ctx["legend"], [])
        self.assertEqual(ctx["summary"], {"tasks": 0, "success": 0, "running": 0, "failed": 0})
        self.assertEqual(ctx["focus_pct"], 50.0)
        self.assertEqual(ctx["task_states"], {})

    def test_requires_start_date_and_now(self):
        with self.assertRaises(ValueError):
            gp.build_run_detail(sample_runs()[3], [], tz=YEKATERINBURG, now=NOW)
        with self.assertRaises(ValueError):
            gp.build_run_detail(sample_runs()[0], [], tz=YEKATERINBURG, now=None)

    def test_detail_tips_are_json_serializable_and_html_free(self):
        for sample, tasks in ((sample_runs()[0], etl_tasks()), (sample_runs()[1], ml_tasks())):
            ctx = self.detail(sample, tasks)
            for task in ctx["tasks"]:
                payloads = [p for p in (task.tip, task.bar.tip if task.bar else None) if p is not None]
                for payload in payloads:
                    raw = json.dumps(payload, ensure_ascii=False)
                    self.assertNotIn("<", raw)
                    self.assertEqual(json.loads(raw), payload)
                    self.assertIsInstance(payload["title"], str)
                    self.assertIsInstance(payload["rows"], list)


# ---------------------------------------------------------------------------
# Page view models
# ---------------------------------------------------------------------------


class ViewModelTests(unittest.TestCase):
    def build(self, selected_date=DAY, now=NOW, today=DAY, error=None):
        return gp.build_view_model(
            selected_date=selected_date,
            runs=sample_runs(),
            now=now,
            tz=YEKATERINBURG,
            today=today,
            error=error,
        )

    def test_today_context(self):
        ctx = self.build()
        self.assertEqual(ctx["selected_date"], DAY)
        self.assertEqual(ctx["selected_date_iso"], "2026-12-26")
        self.assertEqual(ctx["selected_date_label"], "26 декабря 2026")
        self.assertEqual(ctx["selected_date_long"], "суббота, 26 декабря 2026")
        self.assertEqual(ctx["today_iso"], "2026-12-26")
        self.assertTrue(ctx["is_today"])
        self.assertTrue(ctx["show_now_line"])
        self.assertEqual(ctx["now_label"], "17:00")
        self.assertEqual(ctx["timezone_name"], "Asia/Yekaterinburg")
        self.assertEqual(ctx["timezone_offset"], "UTC+05:00")
        self.assertEqual(ctx["timezone_short"], "+05")
        self.assertEqual(ctx["generated_at"], "26.12.2026 17:00:00")
        self.assertEqual(ctx["prev_date_iso"], "2026-12-25")
        self.assertEqual(ctx["next_date_iso"], "2026-12-27")
        self.assertIsNone(ctx["error"])
        self.assertEqual(len(ctx["ticks"]), 13)
        # 17:00 local = 17/24 of the local day.
        self.assertAlmostEqual(ctx["now_pct"], 17 / 24 * 100, places=4)
        self.assertEqual(ctx["now_chip_class"], "")
        self.assertEqual(len(ctx["runs"]), 4)
        self.assertEqual(ctx["summary"], {"runs": 4, "dags": 4, "active": 2, "failed_runs": 1})

    def test_other_date_hides_now_line_and_resets_now_pct(self):
        ctx = self.build(selected_date=date(2026, 12, 20), today=DAY)
        self.assertFalse(ctx["is_today"])
        self.assertFalse(ctx["show_now_line"])
        self.assertEqual(ctx["now_pct"], 0.0)
        self.assertEqual(ctx["now_chip_class"], "")
        # None of the sample runs started on Dec 20, so the day is empty.
        self.assertEqual(ctx["runs"], [])
        self.assertEqual(ctx["summary"]["runs"], 0)

    def test_now_chip_near_edges(self):
        early = self.build(now=utc(2026, 12, 25, 19, 5))  # 00:05 local
        self.assertAlmostEqual(early["now_pct"], 5 / 1440 * 100, places=4)
        self.assertEqual(early["now_chip_class"], "is-start")

        late = self.build(now=utc(2026, 12, 26, 18, 55))  # 23:55 local
        self.assertAlmostEqual(late["now_pct"], 99.6528, places=4)
        self.assertEqual(late["now_chip_class"], "is-end")

    def test_error_is_passed_through(self):
        ctx = self.build(error="Что-то пошло не так")
        self.assertEqual(ctx["error"], "Что-то пошло не так")


# ---------------------------------------------------------------------------
# Task SQL page: log markers, parsing, view model, recorder
# ---------------------------------------------------------------------------


def sql_marker(sql, start, end, state="success", rows=10, error=""):
    return gp.SQL_LOG_PREFIX + json.dumps(
        {"sql": sql, "start": start.isoformat(), "end": end.isoformat(), "state": state, "rows": rows, "error": error},
        ensure_ascii=False,
    )


class ParseSqlLogTests(unittest.TestCase):
    def test_valid_markers_and_noise(self):
        text = "\n".join(
            [
                "[2026-12-26T11:00:00+00:00] {taskinstance.py:1} INFO - Dependencies all met",
                sql_marker("SELECT 1", utc(2026, 12, 26, 11, 0), utc(2026, 12, 26, 11, 0, 5)),
                "some unrelated line",
                sql_marker("SELECT 2", utc(2026, 12, 26, 11, 1), utc(2026, 12, 26, 11, 1, 3), state="failed", error="boom"),
            ]
        )
        queries = gp.parse_sql_log(text)
        self.assertEqual(len(queries), 2)
        self.assertEqual(queries[0]["sql"], "SELECT 1")
        self.assertEqual(queries[0]["state"], "success")
        self.assertEqual(queries[0]["rows"], 10)
        self.assertEqual(queries[1]["state"], "failed")
        self.assertEqual(queries[1]["error"], "boom")

    def test_garbage_is_skipped(self):
        text = "\n".join(
            [
                gp.SQL_LOG_PREFIX + "{broken json",
                gp.SQL_LOG_PREFIX + "[1, 2]",
                gp.SQL_LOG_PREFIX + json.dumps({"start": utc(2026, 12, 26, 11, 0).isoformat()}),
                gp.SQL_LOG_PREFIX + json.dumps({"sql": "SELECT 1"}),
                gp.SQL_LOG_PREFIX + json.dumps({"sql": "  ", "start": utc(2026, 12, 26, 11, 0).isoformat()}),
                gp.SQL_LOG_PREFIX + json.dumps({"sql": "SELECT 1", "start": "not-a-date"}),
                "GANTT_SQLX not a marker",
            ]
        )
        self.assertEqual(gp.parse_sql_log(text), [])
        self.assertEqual(gp.parse_sql_log(""), [])
        self.assertEqual(gp.parse_sql_log(None), [])

    def test_defaults_and_end_clamping(self):
        payload = {"sql": "SELECT 1", "start": utc(2026, 12, 26, 11, 0).isoformat(), "end": utc(2026, 12, 26, 10, 0).isoformat()}
        queries = gp.parse_sql_log(gp.SQL_LOG_PREFIX + json.dumps(payload))
        self.assertEqual(len(queries), 1)
        self.assertEqual(queries[0]["state"], "success")
        self.assertEqual(queries[0]["end"], queries[0]["start"])
        self.assertIsNone(queries[0]["rows"])
        self.assertEqual(queries[0]["error"], "")

    def test_z_suffix_is_parsed(self):
        queries = gp.parse_sql_log(gp.SQL_LOG_PREFIX + json.dumps({"sql": "SELECT 1", "start": "2026-12-26T11:00:00Z"}))
        self.assertEqual(queries[0]["start"], utc(2026, 12, 26, 11, 0))

    def test_queryid_is_parsed_and_defaults_to_empty(self):
        with_id = gp.SQL_LOG_PREFIX + json.dumps(
            {"sql": "SELECT 1", "start": utc(2026, 12, 26, 11, 0).isoformat(), "queryid": " ab:cd "}
        )
        without_id = gp.SQL_LOG_PREFIX + json.dumps({"sql": "SELECT 2", "start": utc(2026, 12, 26, 11, 1).isoformat()})
        queries = gp.parse_sql_log(with_id + "\n" + without_id)
        self.assertEqual(queries[0]["queryid"], "ab:cd")
        self.assertEqual(queries[1]["queryid"], "")

    def test_airflow_logging_prefix_is_tolerated(self):
        line = (
            "[2026-12-26T11:00:00.000+0000] {logging_mixin.py:190} INFO - "
            + sql_marker("SELECT 1", utc(2026, 12, 26, 11, 0), utc(2026, 12, 26, 11, 0, 2))
        )
        queries = gp.parse_sql_log(line)
        self.assertEqual(len(queries), 1)
        self.assertEqual(queries[0]["sql"], "SELECT 1")


class TaskLogPathTests(unittest.TestCase):
    def test_path_follows_airflow_template(self):
        stub = SimpleNamespace(
            dag_id="gantt_demo_sql", run_id="manual__x", task_id="report_runs", map_index=-1, try_number=2
        )
        path = gp.task_log_path(stub)
        self.assertTrue(path.startswith(gp.conf.get("logging", "base_log_folder")))
        self.assertIn("dag_id=gantt_demo_sql", path)
        self.assertIn("run_id=manual__x", path)
        self.assertIn("task_id=report_runs", path)
        self.assertTrue(path.endswith("attempt=2.log"))


class BuildTaskSqlTests(unittest.TestCase):
    def task(self, start=utc(2026, 12, 26, 11, 0), end=utc(2026, 12, 26, 11, 2)):
        return ti("gantt_demo_sql", "manual__sql", "report_runs", RunState.SUCCESS, start, end, operator="PythonOperator")

    def queries(self):
        return [
            {"sql": "SELECT count(*) FROM dag_run", "start": utc(2026, 12, 26, 11, 0, 10), "end": utc(2026, 12, 26, 11, 0, 40), "state": "success", "rows": 1, "error": "", "queryid": "a240988505b05192:4c11b10a00000000"},
            {"sql": "SELECT pg_sleep(30)", "start": utc(2026, 12, 26, 11, 0, 45), "end": utc(2026, 12, 26, 11, 1, 15), "state": "success", "rows": 1, "error": "", "queryid": ""},
        ]

    def build(self, queries=None, task=None, now=NOW):
        return gp.build_task_sql_detail(
            task if task is not None else self.task(),
            self.queries() if queries is None else queries,
            tz=YEKATERINBURG,
            now=now,
        )

    def test_window_rows_and_summary(self):
        ctx = self.build()
        self.assertEqual(ctx["task_id"], "report_runs")
        self.assertEqual(ctx["operator"], "PythonOperator")
        self.assertEqual(len(ctx["ticks"]), 5)
        self.assertEqual(len(ctx["queries"]), 2)
        self.assertEqual(ctx["summary"], {"queries": 2, "success": 2, "failed": 0})
        self.assertEqual([item["state"] for item in ctx["legend"]], ["success"])
        for row in ctx["queries"]:
            self.assertIsNotNone(row.bar)
            self.assertGreaterEqual(row.bar.left, 0.0)
            self.assertLessEqual(row.bar.left + row.bar.width, 100.0)
        self.assertFalse(ctx["show_now_line"])

    def test_sorting_clipping_and_instant(self):
        queries = self.queries()[::-1]
        queries.append({"sql": "SELECT 1", "start": utc(2026, 12, 26, 10, 59), "end": utc(2026, 12, 26, 11, 3), "state": "success", "rows": None, "error": "", "queryid": ""})
        queries.append({"sql": "SELECT instant", "start": utc(2026, 12, 26, 11, 1), "end": utc(2026, 12, 26, 11, 1), "state": "success", "rows": None, "error": "", "queryid": ""})
        ctx = self.build(queries)
        self.assertEqual([row.sql for row in ctx["queries"]][:1], ["SELECT 1"])
        clipped = ctx["queries"][0]
        self.assertIn("В окне задачи", [label for label, _ in clipped.tip["rows"]])
        instant = [row for row in ctx["queries"] if row.sql == "SELECT instant"][0]
        self.assertTrue(instant.bar.is_instant)

    def test_failed_query_and_legend(self):
        queries = self.queries()
        queries[1]["state"] = "failed"
        queries[1]["error"] = "DemoError: boom"
        ctx = self.build(queries)
        self.assertEqual(ctx["queries"][1].state_css, "failed")
        self.assertEqual(ctx["summary"]["failed"], 1)
        self.assertEqual([item["state"] for item in ctx["legend"]], ["success", "failed"])
        self.assertIn("DemoError: boom", [value for _, value in ctx["queries"][1].tip["rows"]])

    def test_queryid_passthrough_and_tooltip(self):
        ctx = self.build()
        self.assertEqual(ctx["queries"][0].queryid, "a240988505b05192:4c11b10a00000000")
        self.assertEqual(ctx["queries"][1].queryid, "")
        labels = [label for label, _ in ctx["queries"][0].tip["rows"]]
        self.assertIn("Query ID", labels)

    def test_empty_queries(self):
        ctx = self.build([])
        self.assertEqual(ctx["queries"], [])
        self.assertEqual(ctx["legend"], [])
        self.assertEqual(ctx["focus_pct"], 50.0)
        self.assertEqual(ctx["summary"]["queries"], 0)

    def test_running_task_has_now_line(self):
        ctx = self.build(task=self.task(end=None))
        self.assertTrue(ctx["show_now_line"])
        self.assertEqual(ctx["end_text"], "выполняется")
        self.assertTrue(ctx["is_running"])

    def test_requires_start_and_now(self):
        with self.assertRaises(ValueError):
            self.build(task=self.task(start=None))
        with self.assertRaises(ValueError):
            self.build(now=None)

    def test_tips_are_json_serializable_and_html_free(self):
        ctx = self.build()
        for row in ctx["queries"]:
            raw = json.dumps(row.tip, ensure_ascii=False)
            self.assertNotIn("<", raw)
            self.assertEqual(json.loads(raw), row.tip)


class SqlRecorderTests(unittest.TestCase):
    class Cursor:
        def __init__(self, fail=False):
            self.fail = fail
            self.rowcount = 7
            self.calls = []
            self.closed = False

        def execute(self, sql, params=None):
            self.calls.append((sql, params))
            if self.fail:
                raise RuntimeError("boom")

        def close(self):
            self.closed = True

    class Conn:
        def __init__(self, fail=False):
            self.cursor_obj = SqlRecorderTests.Cursor(fail)

        def cursor(self):
            return self.cursor_obj

    def test_success_marker(self):
        from gantt_plugin import recorder

        conn = self.Conn()
        buffer = io.StringIO()
        with redirect_stdout(buffer):
            with recorder.record_sql() as rec:
                rows = rec.execute(conn, "SELECT 1")
        self.assertEqual(rows, 7)
        self.assertTrue(conn.cursor_obj.closed)
        queries = gp.parse_sql_log(buffer.getvalue())
        self.assertEqual(len(queries), 1)
        self.assertEqual(queries[0]["sql"], "SELECT 1")
        self.assertEqual(queries[0]["state"], "success")
        self.assertEqual(queries[0]["rows"], 7)
        self.assertLessEqual(queries[0]["start"], queries[0]["end"])

    def test_failed_marker_and_reraise(self):
        from gantt_plugin import recorder

        conn = self.Conn(fail=True)
        buffer = io.StringIO()
        with redirect_stdout(buffer):
            with self.assertRaises(RuntimeError):
                with recorder.record_sql() as rec:
                    rec.execute(conn, "SELECT bad")
        queries = gp.parse_sql_log(buffer.getvalue())
        self.assertEqual(len(queries), 1)
        self.assertEqual(queries[0]["state"], "failed")
        self.assertIn("RuntimeError", queries[0]["error"])
        self.assertTrue(conn.cursor_obj.closed)

    def test_params_forwarded(self):
        from gantt_plugin import recorder

        conn = self.Conn()
        with redirect_stdout(io.StringIO()):
            with recorder.record_sql() as rec:
                rec.execute(conn, "SELECT %s", params=(1,))
        self.assertEqual(conn.cursor_obj.calls, [("SELECT %s", (1,))])

    def test_prefix_matches_plugin_contract(self):
        from gantt_plugin import recorder

        self.assertEqual(recorder.SQL_LOG_PREFIX, gp.SQL_LOG_PREFIX)

    def test_queryid_in_marker(self):
        from gantt_plugin import recorder

        conn = self.Conn()
        buffer = io.StringIO()
        with redirect_stdout(buffer):
            with recorder.record_sql() as rec:
                rec.execute(conn, "SELECT 1", queryid="ab:cd")
        queries = gp.parse_sql_log(buffer.getvalue())
        self.assertEqual(queries[0]["queryid"], "ab:cd")


class ImpalaGraphTests(unittest.TestCase):
    """Smoke tests of the vendored gantt_plugin.impala subpackage."""

    def sample(self, name):
        path = Path(__file__).resolve().parents[1] / "scripts" / "iquery_samples" / f"{name}.profile"
        return path.read_text(encoding="utf-8")

    def test_complex_profile_payload(self):
        from gantt_plugin.impala import build_document_payload, parse_profile_text

        document = parse_profile_text(self.sample("complex_tpcds"), "complex_tpcds")
        payload = build_document_payload(document, source_name="iquery:test")
        query = payload["queries"][0]
        self.assertEqual(query["id"], "a240988505b05192:4c11b10a00000000")
        self.assertGreater(len(query["nodes"]), 10)
        self.assertGreater(len(query["edges"]), 10)
        self.assertTrue(query["hasExecSummary"])

    def test_count_group_profile_payload(self):
        from gantt_plugin.impala import build_document_payload, parse_profile_text

        document = parse_profile_text(self.sample("tpcds_count_group"), "tpcds_count_group")
        payload = build_document_payload(document)
        query = payload["queries"][0]
        self.assertEqual(len(payload["queries"]), 1)
        self.assertGreater(len(query["nodes"]), 3)
        self.assertIn("COUNT", query["sql"].upper())

    def test_render_html_is_self_contained(self):
        from gantt_plugin.impala import build_document_payload, parse_profile_text, render_html

        document = parse_profile_text(self.sample("tpcds_count_group"), "tpcds_count_group")
        payload = build_document_payload(document)
        html_text = render_html(payload, title="Impala query graph — test")
        self.assertIn('id="profile-data"', html_text)
        self.assertIn('"generator":"impala-profile-graph"', html_text)
        self.assertIn("Impala query graph — test", html_text)
        self.assertNotIn("<script src=", html_text)  # vis-network inlined, no CDN
        self.assertGreater(len(html_text), 100_000)


if __name__ == "__main__":
    unittest.main(verbosity=2)
