"""Demo ML pipeline with parallel branches for the Gantt plugin.

Two preprocessing tasks run in parallel, so the Gantt chart shows overlapping
bars inside one DAG run. The whole run takes about 3.5 minutes.
"""

from __future__ import annotations

import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="gantt_demo_ml",
    description="Demo ML pipeline with parallel branches (about 3.5 minutes)",
    doc_md=__doc__,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=3,
    default_args={"owner": "airflow", "retries": 0},
    tags=["gantt-demo", "ml"],
) as dag:
    preprocess_users = BashOperator(
        task_id="preprocess_users",
        bash_command="echo 'Preprocessing user features...' && sleep 45 && echo 'User features ready'",
    )
    preprocess_events = BashOperator(
        task_id="preprocess_events",
        bash_command="echo 'Preprocessing event stream...' && sleep 70 && echo 'Event features ready'",
    )
    feature_join = BashOperator(
        task_id="feature_join",
        bash_command="echo 'Joining feature tables...' && sleep 25 && echo 'Feature store updated'",
    )
    train = BashOperator(
        task_id="train",
        bash_command="echo 'Training the recommendation model...' && sleep 65 && echo 'Model trained'",
    )
    evaluate = BashOperator(
        task_id="evaluate",
        bash_command="echo 'Evaluating model quality...' && sleep 25 && echo 'AUC = 0.87'",
    )
    publish_report = BashOperator(
        task_id="publish_report",
        bash_command="echo 'Publishing the experiment report...' && sleep 20 && echo 'Report published'",
    )

    [preprocess_users, preprocess_events] >> feature_join >> train >> evaluate >> publish_report
