"""Demo DAG with real SQL queries recorded for the Gantt task SQL page.

Each task executes SQL against the stand's PostgreSQL (the Airflow metadata
database, via sqlalchemy engine built from ``[database] sql_alchemy_conn`` —
no Airflow Connection needed) through ``gantt_plugin.record_sql()``.
The recorder prints ``GANTT_SQL`` markers into the task log; the plugin's
``/gantt/task/`` page turns them into a Gantt chart of the queries.

Queries mix ``pg_sleep()`` (visible bars) with real aggregates over the
Airflow metadata tables and ``generate_series``.
"""

from __future__ import annotations

import pendulum
from sqlalchemy import create_engine

from airflow import DAG
from airflow.configuration import conf
from airflow.operators.python import PythonOperator

from gantt_plugin import record_sql


def _raw_connection():
    engine = create_engine(conf.get("database", "sql_alchemy_conn"))
    return engine.raw_connection()


def _report_runs(**context):
    conn = _raw_connection()
    try:
        with record_sql() as rec:
            rec.execute(conn, "SELECT count(*) AS runs FROM dag_run")
            rec.execute(conn, "SELECT pg_sleep(6)")
            rec.execute(
                conn,
                "SELECT dag_id, count(*) AS runs, max(start_date) AS last_start "
                "FROM dag_run GROUP BY dag_id ORDER BY runs DESC LIMIT 20",
            )
            rec.execute(conn, "SELECT pg_sleep(4)")
            rec.execute(conn, "SELECT state, count(*) AS runs FROM dag_run GROUP BY state ORDER BY runs DESC")
        conn.commit()
    finally:
        conn.close()


def _report_tasks(**context):
    conn = _raw_connection()
    try:
        with record_sql() as rec:
            rec.execute(conn, "SELECT count(*) AS tasks FROM task_instance")
            rec.execute(conn, "SELECT pg_sleep(5)")
            rec.execute(
                conn,
                "SELECT task_id, state, count(*) AS n FROM task_instance "
                "GROUP BY task_id, state ORDER BY n DESC LIMIT 30",
            )
            rec.execute(
                conn,
                "SELECT ti.dag_id, count(*) AS tasks, avg(EXTRACT(EPOCH FROM (ti.end_date - ti.start_date))) AS avg_s "
                "FROM task_instance ti WHERE ti.start_date IS NOT NULL AND ti.end_date IS NOT NULL "
                "GROUP BY ti.dag_id ORDER BY tasks DESC",
            )
            rec.execute(conn, "SELECT pg_sleep(3)")
        conn.commit()
    finally:
        conn.close()


def _heavy_series(**context):
    conn = _raw_connection()
    try:
        with record_sql() as rec:
            rec.execute(conn, "SELECT count(*) AS n FROM generate_series(1, 2000000) AS g(i)")
            rec.execute(conn, "SELECT pg_sleep(8)")
            rec.execute(
                conn,
                "SELECT i % 97 AS bucket, count(*) AS n, avg(i) AS avg_i "
                "FROM generate_series(1, 3000000) AS g(i) GROUP BY 1 ORDER BY 1",
            )
            rec.execute(conn, "SELECT pg_sleep(3)")
        conn.commit()
    finally:
        conn.close()


with DAG(
    dag_id="gantt_demo_sql",
    description="Demo SQL pipeline (about 1 minute) recorded for the task SQL Gantt page",
    doc_md=__doc__,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=3,
    default_args={"owner": "airflow", "retries": 0},
    tags=["gantt-demo", "sql"],
) as dag:
    report_runs = PythonOperator(task_id="report_runs", python_callable=_report_runs)
    report_tasks = PythonOperator(task_id="report_tasks", python_callable=_report_tasks)
    heavy_series = PythonOperator(task_id="heavy_series", python_callable=_heavy_series)

    [report_runs, report_tasks] >> heavy_series
