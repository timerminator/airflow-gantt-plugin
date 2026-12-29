"""Seed a 50-run demo day for the Gantt chart (synthetic metadata only).

The script inserts 50 finished DAG runs directly into Airflow's metadata
database (no tasks are executed):

* 46 runs of the new ``gantt_demo_many`` DAG (3 tasks each);
* one run of ``gantt_demo_etl`` (4 tasks);
* one run of ``gantt_demo_ml`` (6 tasks, parallel preprocessing);
* one run of ``gantt_demo_failing`` (4 tasks, failed run);
* one run of ``gantt_demo_sql`` (3 tasks with recorded SQL queries).

For every seeded task except the Bash-only ``gantt_demo_failing`` run the
script also writes a synthetic task log (``attempt=1.log``) with
``GANTT_SQL`` markers inside the task window, so the ``/gantt/task/`` SQL
Gantt page is demoable without triggering real DAGs. The failing run keeps
marker-free logs to showcase the empty state.

The script also ensures the ``iquery`` table (queryid TEXT PRIMARY KEY,
queryprofile TEXT) exists in the metadata database and upserts two demo
Impala profiles from ``scripts/iquery_samples/``; the first two markers of
each seeded task carry those test queryids, so clicking a query opens the
Impala execution graph page (``/gantt/query/``).

Every run has its own start and finish time, and the displayed ``HH:MM``
labels of all 50 starts and all 50 finishes are unique. By default the runs
are spread over the current local day up to a few minutes before "now" (or
over the whole day when run early in the morning / for another date).

Run it inside the scheduler container (``scripts`` is mounted read-only):

    docker compose exec -T airflow-scheduler python /opt/airflow/scripts/seed_demo_runs.py --replace
    docker compose exec -T airflow-scheduler python /opt/airflow/scripts/seed_demo_runs.py --date 2026-12-26 --replace --count 50

``--replace`` removes only demo runs (``dag_id`` starting with ``gantt_demo_``)
that start on the target date (together with their synthetic log directories),
then inserts the freshly generated 50 runs.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import sys
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pendulum
from airflow.configuration import conf
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance
from airflow.settings import Session
from airflow.utils.types import DagRunType
from sqlalchemy import delete, insert, text as sa_text

PLUGINS_DIR = Path(__file__).resolve().parents[1] / "plugins"
if str(PLUGINS_DIR) not in sys.path:
    sys.path.insert(0, str(PLUGINS_DIR))

from gantt_plugin import SQL_LOG_PREFIX, task_log_path  # noqa: E402

UTC = timezone.utc

DEMO_DAG_PREFIX = "gantt_demo_"
MANY_DAG_ID = "gantt_demo_many"
ETL_DAG_ID = "gantt_demo_etl"
ML_DAG_ID = "gantt_demo_ml"
FAILING_DAG_ID = "gantt_demo_failing"
SQL_DAG_ID = "gantt_demo_sql"

# Which generated run is replaced by one of the interactive showcase DAGs.
SPECIAL_AT = {7: ETL_DAG_ID, 12: SQL_DAG_ID, 21: FAILING_DAG_ID, 38: ML_DAG_ID}


@dataclass
class PlannedTask:
    task_id: str
    state: str
    start: datetime
    end: datetime
    priority_weight: int = 1
    try_number: int = 1
    operator: str = "BashOperator"


@dataclass
class PlannedRun:
    dag_id: str
    state: str
    start: datetime
    end: datetime
    tasks: list[PlannedTask] = field(default_factory=list)
    kind: str = MANY_DAG_ID


def get_airflow_timezone():
    raw = (conf.get("core", "default_timezone", fallback="utc") or "utc").strip()
    if raw.lower() == "system":
        return pendulum.local_timezone()
    try:
        return pendulum.timezone(raw)
    except Exception:  # pragma: no cover - defensive
        return pendulum.timezone("UTC")


def day_bounds_utc(selected: date, tz) -> tuple[datetime, datetime]:
    start_local = pendulum.datetime(selected.year, selected.month, selected.day, 0, 0, 0, tz=tz)
    end_local = start_local.add(days=1)
    return start_local.in_timezone(UTC), end_local.in_timezone(UTC)


def _utc(value: datetime) -> datetime:
    return value.astimezone(UTC)


def _mk_tasks(start: datetime, specs: list[tuple[str, str, float, float, int]]) -> list[PlannedTask]:
    """Build tasks from (task_id, state, offset_sec, duration_sec, priority) tuples."""
    tasks: list[PlannedTask] = []
    for task_id, state, offset, duration, priority in specs:
        task_start = start + timedelta(seconds=offset)
        task_end = task_start + timedelta(seconds=duration)
        tasks.append(
            PlannedTask(
                task_id=task_id,
                state=state,
                start=task_start,
                end=task_end,
                priority_weight=priority,
                try_number=0 if state == "upstream_failed" else 1,
            )
        )
    return tasks


def _finish_run(run: PlannedRun) -> PlannedRun:
    last = max(task.end for task in run.tasks)
    run.end = last + timedelta(milliseconds=130)
    return run


def build_etl(start: datetime) -> PlannedRun:
    tasks = _mk_tasks(
        start,
        [
            ("extract", "success", 0.2, 30.2, 4),
            ("transform", "success", 30.8, 55.2, 3),
            ("validate", "success", 56.2, 25.2, 2),
            ("load", "success", 81.6, 35.2, 1),
        ],
    )
    return _finish_run(PlannedRun(ETL_DAG_ID, "success", start, start, tasks, kind=ETL_DAG_ID))


def build_ml(start: datetime) -> PlannedRun:
    tasks = _mk_tasks(
        start,
        [
            ("preprocess_users", "success", 0.2, 45.2, 5),
            ("preprocess_events", "success", 0.2, 70.2, 5),
            ("feature_join", "success", 71.0, 25.2, 4),
            ("train", "success", 96.4, 65.2, 3),
            ("evaluate", "success", 161.8, 25.2, 2),
            ("publish_report", "success", 187.2, 20.2, 1),
        ],
    )
    return _finish_run(PlannedRun(ML_DAG_ID, "success", start, start, tasks, kind=ML_DAG_ID))


def build_failing(start: datetime) -> PlannedRun:
    tasks = _mk_tasks(
        start,
        [
            ("prepare", "success", 0.2, 20.2, 4),
            ("risky_check", "failed", 21.3, 30.2, 3),
            ("notify_success", "upstream_failed", 51.6, 0.0, 1),
            ("notify_failure", "success", 51.9, 20.2, 1),
        ],
    )
    return _finish_run(PlannedRun(FAILING_DAG_ID, "failed", start, start, tasks, kind=FAILING_DAG_ID))


def build_sql(start: datetime) -> PlannedRun:
    tasks = _mk_tasks(
        start,
        [
            ("report_runs", "success", 0.2, 22.2, 5),
            ("report_tasks", "success", 0.2, 26.2, 5),
            ("heavy_series", "success", 27.0, 24.2, 3),
        ],
    )
    for task in tasks:
        task.operator = "PythonOperator"
    return _finish_run(PlannedRun(SQL_DAG_ID, "success", start, start, tasks, kind=SQL_DAG_ID))


def build_many(start: datetime, duration: float, failed: bool) -> PlannedRun:
    prepare_d = round(duration * 0.26, 1)
    process_d = round(duration * 0.44, 1)
    tasks = _mk_tasks(
        start,
        [
            ("prepare", "success", 0.2, prepare_d, 3),
            ("process", "failed" if failed else "success", 0.2 + prepare_d + 0.4, process_d, 2),
        ],
    )
    publish_start = 0.2 + prepare_d + 0.4 + process_d + 0.4
    if failed:
        tasks.extend(
            _mk_tasks(
                start,
                [("publish", "upstream_failed", publish_start - 0.3, 0.0, 1)],
            )
        )
        return _finish_run(PlannedRun(MANY_DAG_ID, "failed", start, start, tasks, kind=MANY_DAG_ID))
    publish_d = max(10.0, duration - publish_start - 0.3)
    tasks.extend(_mk_tasks(start, [("publish", "success", publish_start, publish_d, 1)]))
    return _finish_run(PlannedRun(MANY_DAG_ID, "success", start, start, tasks, kind=MANY_DAG_ID))


def plan_day(
    selected: date,
    tz,
    count: int,
    now_utc: datetime,
    full_day: bool = False,
) -> tuple[list[PlannedRun], str]:
    day_start, day_end = day_bounds_utc(selected, tz)
    today_local = now_utc.astimezone(tz).date()

    window_start = day_start + timedelta(seconds=120)
    full_window_end = day_end - timedelta(seconds=120)

    # Prefer finishing the whole demo before "now" when there is enough room
    # (>= 8 minutes per run, so every row stays readable and distinct).
    cutoff_now = now_utc - timedelta(minutes=2)
    use_now = (
        not full_day
        and selected == today_local
        and (cutoff_now - window_start).total_seconds() >= count * 8 * 60
    )
    window_end = cutoff_now if use_now else full_window_end
    window_end = window_end.replace(microsecond=0)
    mode = "до текущего времени" if use_now else "на весь день"

    slot = (window_end - window_start).total_seconds() / count
    if slot < 8 * 60:
        raise ValueError(
            f"Слишком мало времени для {count} разных запусков: слот {slot / 60:.1f} мин. "
            "Укажите --full-day или другую дату."
        )

    rng = random.Random(int(selected.strftime("%Y%m%d")) * 100 + count)
    runs: list[PlannedRun] = []
    for index in range(count):
        base = window_start + timedelta(seconds=index * slot)
        jitter = rng.uniform(0.04, 0.14) * slot
        start = (base + timedelta(seconds=round(jitter))).replace(microsecond=0)

        special = SPECIAL_AT.get(index) if count >= 50 else None
        if special == ETL_DAG_ID:
            run = build_etl(start)
        elif special == FAILING_DAG_ID:
            run = build_failing(start)
        elif special == ML_DAG_ID:
            run = build_ml(start)
        elif special == SQL_DAG_ID:
            run = build_sql(start)
        else:
            min_dur = max(45.0, slot * 0.15)
            max_dur = slot * 0.45
            duration = round(rng.uniform(min_dur, max_dur), 1)
            failed = index % 13 == 5
            run = build_many(start, duration, failed)
        runs.append(run)

    runs.sort(key=lambda run: run.start)
    _validate_runs(runs, tz, day_start, day_end)
    return runs, mode


def _validate_runs(runs: list[PlannedRun], tz, day_start: datetime, day_end: datetime) -> None:
    if len(runs) != len({(run.dag_id, run.start) for run in runs}):
        raise ValueError("Обнаружены одинаковые старты запусков")
    start_labels = [run.start.astimezone(tz).strftime("%H:%M") for run in runs]
    end_labels = [run.end.astimezone(tz).strftime("%H:%M") for run in runs]
    if len(set(start_labels)) != len(runs):
        dupes = [label for label, n in Counter(start_labels).items() if n > 1]
        raise ValueError(f"Время старта (HH:MM) повторяется: {dupes}")
    if len(set(end_labels)) != len(runs):
        dupes = [label for label, n in Counter(end_labels).items() if n > 1]
        raise ValueError(f"Время финиша (HH:MM) повторяется: {dupes}")
    for run in runs:
        if not (day_start <= run.start < run.end <= day_end):
            raise ValueError(f"Запуск {run.dag_id} {run.start}–{run.end} выходит за границы дня")
        if any(run.start <= prev_end for prev_end in ()):  # pragma: no cover - placeholder
            pass


def _run_id(start_utc: datetime) -> str:
    return f"manual__{start_utc.strftime('%Y-%m-%dT%H:%M:%S')}+00:00"


def delete_demo_runs(session, selected: date, tz) -> int:
    day_start, day_end = day_bounds_utc(selected, tz)
    day_filter = (
        DagRun.dag_id.like(f"{DEMO_DAG_PREFIX}%"),
        DagRun.start_date >= day_start,
        DagRun.start_date < day_end,
    )
    pairs = session.query(DagRun.dag_id, DagRun.run_id).filter(*day_filter).all()
    if not pairs:
        return 0
    run_ids = [row[1] for row in pairs]
    # Core DELETE statements avoid ORM cascade walking unrelated Airflow tables.
    session.execute(
        delete(TaskInstance).where(
            TaskInstance.dag_id.like(f"{DEMO_DAG_PREFIX}%"),
            TaskInstance.run_id.in_(run_ids),
        ),
        execution_options={"synchronize_session": False},
    )
    result = session.execute(
        delete(DagRun).where(*day_filter),
        execution_options={"synchronize_session": False},
    )
    for dag_id, run_id in pairs:
        ti_stub = SimpleNamespace(dag_id=dag_id, run_id=run_id, task_id="stub", map_index=-1, try_number=1)
        run_dir = os.path.dirname(os.path.dirname(task_log_path(ti_stub)))
        shutil.rmtree(run_dir, ignore_errors=True)
    return int(result.rowcount or 0)


IQUERY_SAMPLES_DIR = Path(__file__).resolve().parent / "iquery_samples"
# Test queryids: the ids printed inside the bundled sample profiles.
IQUERY_DEMO_PROFILES = [
    ("a240988505b05192:4c11b10a00000000", "complex_tpcds.profile"),
    ("7040d1f43aed2f6d:25a35ee300000000", "tpcds_count_group.profile"),
]


def ensure_iquery_profiles(session) -> int:
    """Create the iquery table if needed and upsert the demo Impala profiles."""
    session.execute(
        sa_text("CREATE TABLE IF NOT EXISTS iquery (queryid TEXT PRIMARY KEY, queryprofile TEXT NOT NULL)")
    )
    for queryid, filename in IQUERY_DEMO_PROFILES:
        profile_text = (IQUERY_SAMPLES_DIR / filename).read_text(encoding="utf-8")
        session.execute(
            sa_text(
                "INSERT INTO iquery (queryid, queryprofile) VALUES (:queryid, :profile) "
                "ON CONFLICT (queryid) DO UPDATE SET queryprofile = EXCLUDED.queryprofile"
            ),
            {"queryid": queryid, "profile": profile_text},
        )
    return len(IQUERY_DEMO_PROFILES)


SQL_POOL = [
    "SELECT count(*) AS runs FROM dag_run",
    "SELECT dag_id, count(*) AS runs FROM dag_run GROUP BY dag_id ORDER BY runs DESC LIMIT 20",
    "SELECT state, count(*) AS n FROM task_instance GROUP BY state ORDER BY n DESC",
    "SELECT task_id, avg(duration) AS avg_s FROM task_instance GROUP BY task_id ORDER BY avg_s DESC LIMIT 15",
    "SELECT i % 97 AS bucket, count(*) AS n FROM generate_series(1, 500000) AS g(i) GROUP BY 1 ORDER BY 1",
    "SELECT date_trunc('hour', start_date) AS h, count(*) FROM dag_run GROUP BY 1 ORDER BY 1",
]


def write_task_logs(runs: list[PlannedRun], rng: random.Random) -> int:
    """Write synthetic task logs with GANTT_SQL markers inside each task window."""
    written = 0
    for run in runs:
        run_id = _run_id(run.start)
        for task in run.tasks:
            if task.try_number < 1:
                continue  # never executed (upstream_failed): no log
            if run.dag_id == FAILING_DAG_ID:
                # Bash-only DAG in reality: plain log without markers (empty state).
                ti_stub = SimpleNamespace(
                    dag_id=run.dag_id, run_id=run_id, task_id=task.task_id, map_index=-1, try_number=task.try_number
                )
                path = task_log_path(ti_stub)
                os.makedirs(os.path.dirname(path), exist_ok=True)
                with open(path, "w", encoding="utf-8") as log_file:
                    log_file.write(
                        f"[{task.start.isoformat()}] {{bash.py:1}} INFO - Running bash command (demo seed)\n"
                        f"[{task.end.isoformat()}] {{bash.py:2}} INFO - Command finished (demo seed)\n"
                    )
                written += 1
                continue
            ti_stub = SimpleNamespace(
                dag_id=run.dag_id,
                run_id=run_id,
                task_id=task.task_id,
                map_index=-1,
                try_number=task.try_number,
            )
            path = task_log_path(ti_stub)
            span = max((task.end - task.start).total_seconds(), 1.0)
            count = rng.randint(2, 4)
            lines = [
                f"[{task.start.isoformat()}] {{taskinstance.py:1}} INFO - Demo seed log for {task.task_id}",
            ]
            cursor = task.start + timedelta(seconds=span * 0.03)
            for index in range(count):
                slice_end = task.start + timedelta(seconds=span * (0.03 + 0.94 * (index + 1) / count))
                q_start = cursor
                q_end = max(slice_end - timedelta(seconds=span * 0.02), q_start)
                failed = task.state == "failed" and index == count - 1
                payload = {
                    "sql": SQL_POOL[(index + len(task.task_id)) % len(SQL_POOL)],
                    "start": q_start.isoformat(),
                    "end": q_end.isoformat(),
                    "state": "failed" if failed else "success",
                    "rows": rng.randint(1, 5000),
                    "error": "DemoError: synthetic query failure" if failed else "",
                    "queryid": IQUERY_DEMO_PROFILES[index][0] if index < len(IQUERY_DEMO_PROFILES) else "",
                }
                lines.append(SQL_LOG_PREFIX + json.dumps(payload, ensure_ascii=False))
                cursor = slice_end
            lines.append(f"[{task.end.isoformat()}] {{taskinstance.py:2}} INFO - Task finished (demo seed)")
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w", encoding="utf-8") as log_file:
                log_file.write("\n".join(lines) + "\n")
            written += 1
    return written


def insert_runs(session, runs: list[PlannedRun]) -> None:
    dag_rows = []
    ti_rows = []
    for run in runs:
        run_id = _run_id(run.start)
        dag_rows.append(
            {
                "dag_id": run.dag_id,
                "run_id": run_id,
                "execution_date": run.start,
                "start_date": run.start,
                "end_date": run.end,
                "state": run.state,
                "run_type": DagRunType.MANUAL.value,
                "external_trigger": True,
                "data_interval_start": run.start,
                "data_interval_end": run.start,
                "updated_at": run.end,
                "clear_number": 0,
            }
        )
        for task in run.tasks:
            ti_rows.append(
                {
                    "task_id": task.task_id,
                    "dag_id": run.dag_id,
                    "run_id": run_id,
                    "map_index": -1,
                    "start_date": task.start,
                    "end_date": task.end,
                    "duration": round((task.end - task.start).total_seconds(), 6),
                    "state": task.state,
                    "try_number": task.try_number,
                    "max_tries": 0,
                    "hostname": "demo-seed",
                    "unixname": "airflow",
                    "job_id": None,
                    "pool": "default_pool",
                    "pool_slots": 1,
                    "queue": "default",
                    "priority_weight": task.priority_weight,
                    "operator": task.operator,
                    "custom_operator_name": (
                        "airflow.operators.python.PythonOperator"
                        if task.operator == "PythonOperator"
                        else "airflow.operators.bash.BashOperator"
                    ),
                    "queued_dttm": task.start,
                    "executor": "LocalExecutor",
                    "updated_at": task.end,
                    "task_display_name": task.task_id,
                }
            )
    session.execute(
        insert(DagRun),
        dag_rows,
        execution_options={"synchronize_session": False},
    )
    session.execute(
        insert(TaskInstance),
        ti_rows,
        execution_options={"synchronize_session": False},
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--date", help="Local date YYYY-MM-DD (default: today in Airflow timezone)")
    parser.add_argument("--count", type=int, default=50, help="How many runs to generate (default: 50)")
    parser.add_argument("--replace", action="store_true", help="Delete existing gantt_demo_* runs on that date first")
    parser.add_argument("--full-day", action="store_true", help="Spread runs across the whole day instead of up to now")
    parser.add_argument("--dry-run", action="store_true", help="Only print the planned runs, do not write to the DB")
    return parser.parse_args()


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    args = parse_args()
    if args.count < 3 or args.count > 200:
        print("--count должен быть от 3 до 200", file=sys.stderr)
        return 2

    tz = get_airflow_timezone()
    now_utc = pendulum.now("UTC")
    if args.date:
        try:
            selected = date.fromisoformat(args.date)
        except ValueError:
            print(f"Некорректная дата: {args.date!r}. Ожидается YYYY-MM-DD", file=sys.stderr)
            return 2
    else:
        selected = now_utc.astimezone(tz).date()

    try:
        runs, mode = plan_day(selected, tz, args.count, now_utc, full_day=args.full_day)
    except ValueError as exc:
        print(f"Ошибка планирования: {exc}", file=sys.stderr)
        return 2

    start_labels = [run.start.astimezone(tz).strftime("%H:%M") for run in runs]
    end_labels = [run.end.astimezone(tz).strftime("%H:%M") for run in runs]
    counts = Counter(run.dag_id for run in runs)
    states = Counter(run.state for run in runs)
    print(f"Дата: {selected.isoformat()} ({getattr(tz, 'name', tz)}), режим: {mode}")
    print(f"Запусков: {len(runs)} | по DAG: {dict(counts)} | по статусам: {dict(states)}")
    print(f"Уникальных стартов HH:MM: {len(set(start_labels))}, финишей HH:MM: {len(set(end_labels))}")
    print(f"Первый: {start_labels[0]}–{end_labels[0]}, последний: {start_labels[-1]}–{end_labels[-1]}")
    if args.dry_run:
        for run in runs:
            print(
                f"  {run.start.astimezone(tz).strftime('%H:%M:%S')}–{run.end.astimezone(tz).strftime('%H:%M:%S')} "
                f"{run.state:7} {run.dag_id:18} tasks={len(run.tasks)}"
            )
        return 0

    with Session() as session:
        removed = delete_demo_runs(session, selected, tz) if args.replace else 0
        if not args.replace:
            day_start, day_end = day_bounds_utc(selected, tz)
            existing = (
                session.query(DagRun.dag_id)
                .filter(
                    DagRun.dag_id.like(f"{DEMO_DAG_PREFIX}%"),
                    DagRun.start_date >= day_start,
                    DagRun.start_date < day_end,
                )
                .count()
            )
            if existing and existing + len(runs) != len(runs):
                print(
                    f"На {selected.isoformat()} уже есть {existing} демо-запусков. "
                    "Запустите с --replace, чтобы заменить их на ровно 50 новых.",
                    file=sys.stderr,
                )
                return 2
        profiles = ensure_iquery_profiles(session)
        insert_runs(session, runs)
        session.commit()

    rng = random.Random(int(selected.strftime("%Y%m%d")) * 100 + args.count + 1)
    logs_written = write_task_logs(runs, rng)

    print(f"Удалено старых демо-запусков: {removed}. Вставлено: {len(runs)} запусков, {sum(len(r.tasks) for r in runs)} задач.")
    print(f"Записано синтетических логов задач с GANTT_SQL-маркерами: {logs_written}.")
    print(f"Таблица iquery: загружено/обновлено демо-профилей Impala: {profiles}.")
    print("Откройте http://localhost:8080/gantt/ — должно быть 50 строк без прокрутки на десктопе.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
