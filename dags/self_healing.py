"""Airflow DAG (airflow is a runtime dependency, not needed for the unit tests)."""
from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator

from pipeline.healing import decide


def validate_and_branch(**ctx):
    # In production: run the Great Expectations checkpoint for ctx["ds"] and read any upstream error from XCom.
    passed, error = True, None
    return decide(passed, error, attempt=ctx["ti"].try_number - 1)


with DAG("self_healing_pipeline", start_date=datetime(2026, 1, 1), schedule="@hourly", catchup=False) as dag:
    branch = BranchPythonOperator(task_id="validate_data_quality", python_callable=validate_and_branch)
    branch >> [EmptyOperator(task_id=t) for t in ("process_data_emr", "quarantine_batch", "self_heal_retry_batch", "alert_unrecoverable")]
