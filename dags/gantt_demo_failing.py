"""Demo pipeline that fails on purpose for the Gantt plugin.

It produces a failed DAG run: ``prepare`` succeeds, ``risky_check`` fails,
``notify_failure`` runs because of ``trigger_rule="one_failed"`` and
``notify_success`` is marked ``upstream_failed`` (it has no start time and is
therefore not shown as a bar on the timeline).
"""

from __future__ import annotations

import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="gantt_demo_failing",
    description="Demo pipeline with a failing task (about 1 minute)",
    doc_md=__doc__,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=3,
    default_args={"owner": "airflow", "retries": 0},
    tags=["gantt-demo", "failure"],
) as dag:
    prepare = BashOperator(
        task_id="prepare",
        bash_command="echo 'Preparing data for quality checks...' && sleep 20 && echo 'Prepared'",
    )
    risky_check = BashOperator(
        task_id="risky_check",
        bash_command=(
            "echo 'Running a strict data quality check...' && sleep 30 && "
            "echo 'ERROR: 3.7% of rows have a negative amount' >&2 && exit 1"
        ),
    )
    notify_failure = BashOperator(
        task_id="notify_failure",
        trigger_rule="one_failed",
        bash_command="echo 'Sending failure notification to the data team...' && sleep 20 && echo 'Notification sent'",
    )
    notify_success = BashOperator(
        task_id="notify_success",
        trigger_rule="all_success",
        bash_command="echo 'Sending success notification...' && sleep 10 && echo 'Notification sent'",
    )

    prepare >> risky_check
    risky_check >> notify_failure
    risky_check >> notify_success
