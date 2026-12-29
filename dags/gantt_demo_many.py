"""Demo DAG for the "many runs a day" Gantt example.

The local demo stand seeds 50 finished runs of this DAG (together with a few
runs of the other demo DAGs) directly into the metadata database so that the
day chart shows a realistic dense schedule. The DAG itself is a tiny real
pipeline with three sequential tasks; it can also be triggered manually.
"""

from __future__ import annotations

import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="gantt_demo_many",
    description="Demo pipeline used for the 50-runs-a-day Gantt example",
    doc_md=__doc__,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=50,
    default_args={"owner": "airflow", "retries": 0},
    tags=["gantt-demo", "many"],
) as dag:
    prepare = BashOperator(
        task_id="prepare",
        bash_command="echo 'Preparing the input data...'",
    )
    process = BashOperator(
        task_id="process",
        bash_command="echo 'Processing the data...'",
    )
    publish = BashOperator(
        task_id="publish",
        bash_command="echo 'Publishing the result...'",
    )

    prepare >> process >> publish
