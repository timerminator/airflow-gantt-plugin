"""Demo ETL pipeline for the Gantt plugin.

Tasks intentionally sleep for tens of seconds so that the run (about 2.5 minutes)
is clearly visible as a bar on the 24-hour Gantt timeline. The DAG has no
schedule and is only started manually.
"""

from __future__ import annotations

import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="gantt_demo_etl",
    description="Demo ETL pipeline (about 2.5 minutes) for the Gantt chart plugin",
    doc_md=__doc__,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=3,
    default_args={"owner": "airflow", "retries": 0},
    tags=["gantt-demo", "etl"],
) as dag:
    extract = BashOperator(
        task_id="extract",
        bash_command="echo 'Extracting orders from the source system...' && sleep 30 && echo 'Extracted 1250 rows'",
    )
    transform = BashOperator(
        task_id="transform",
        bash_command="echo 'Cleaning and transforming orders...' && sleep 55 && echo 'Transformation finished'",
    )
    validate = BashOperator(
        task_id="validate",
        bash_command="echo 'Running data quality checks...' && sleep 25 && echo 'All checks passed'",
    )
    load = BashOperator(
        task_id="load",
        bash_command="echo 'Loading data into the warehouse...' && sleep 35 && echo 'Load finished'",
    )

    extract >> transform >> validate >> load
