from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from clinical_trials_pipeline.pipeline import (
    build_products,
    extract_studies,
    standardize_studies,
    validate_studies,
)


with DAG(
    dag_id="clinical_trials_pipeline",
    description="Ingest, validate, and curate hemochromatosis clinical trials",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["clinical-trials", "data-pipeline"],
) as dag:
    extract = PythonOperator(
        task_id="extract",
        python_callable=extract_studies,
        op_kwargs={"run_id": "{{ ts_nodash }}"},
    )
    standardize = PythonOperator(
        task_id="standardize",
        python_callable=standardize_studies,
        op_kwargs={"run_id": "{{ ts_nodash }}"},
    )
    validate = PythonOperator(
        task_id="validate",
        python_callable=validate_studies,
        op_kwargs={"run_id": "{{ ts_nodash }}"},
    )
    model = PythonOperator(
        task_id="model",
        python_callable=build_products,
        op_kwargs={"run_id": "{{ ts_nodash }}"},
    )

    extract >> standardize >> validate >> model
