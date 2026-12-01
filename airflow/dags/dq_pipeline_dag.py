"""Phase 8: one monthly Airflow DAG for the data quality pipeline.

    ingest -> profile -> detect -> athena_checks -> dbt_run_test

Each task calls one function from src/, running inside our own venv (DQ_PYTHON),
so Airflow's packages and our packages never conflict.
The DAG run's logical date says which month to process (2024-06-01 -> June 2024).

Backfill the 8 project months (inside the container):
    airflow backfill create --dag-id nyc_taxi_dq_pipeline \
        --from-date 2024-06-01 --to-date 2025-01-01 --max-active-runs 1
"""

import pendulum
from airflow.providers.standard.operators.python import ExternalPythonOperator
from airflow.sdk import DAG

# Python of the venv we built in airflow/Dockerfile
DQ_PYTHON = "/home/airflow/dq-venv/bin/python"

# run_id returned by the ingest task (Airflow stores return values in XCom)
RUN_ID = "{{ ti.xcom_pull(task_ids='ingest') }}"


# The functions below run in our venv. ExternalPythonOperator copies only the code of
# the function, so every import has to be inside the function.

# Task 1: download the month and write it to S3; returns the new run_id
def ingest(year, month):
    from src.pipeline import step_ingest
    return step_ingest(int(year), int(month))


# Task 2: profile the curated data and store it in PostgreSQL
def profile(run_id):
    from src.pipeline import step_profile
    step_profile(run_id)


# Task 3: schema drift, row-count anomaly and null-spike checks
def detect(run_id):
    from src.pipeline import step_detect
    step_detect(run_id)


# Task 4: Glue catalog sync (crawler only if needed) + Athena check query
def athena_checks(run_id):
    from src.pipeline import step_athena_checks
    step_athena_checks(run_id)


# Task 5: rebuild the dbt reporting views and run the dbt tests
def dbt_run_test():
    from src.run_dbt import run_dbt
    run_dbt()


with DAG(
    dag_id="nyc_taxi_dq_pipeline",
    description="Monthly NYC Green Taxi ingestion + data quality checks",
    schedule="@monthly",                                    # one run per month
    start_date=pendulum.datetime(2024, 6, 1, tz="UTC"),     # first month: 2024-06
    end_date=pendulum.datetime(2025, 1, 1, tz="UTC"),       # last month: 2025-01
    catchup=False,           # we start old months on purpose with a backfill command
    max_active_runs=1,       # months must run in order: detection compares with earlier months
    tags=["data-quality"],
) as dag:
    ingest_task = ExternalPythonOperator(
        task_id="ingest", python=DQ_PYTHON, python_callable=ingest, expect_airflow=False,
        op_kwargs={"year": "{{ logical_date.year }}", "month": "{{ logical_date.month }}"},
    )
    profile_task = ExternalPythonOperator(
        task_id="profile", python=DQ_PYTHON, python_callable=profile, expect_airflow=False,
        op_kwargs={"run_id": RUN_ID},
    )
    detect_task = ExternalPythonOperator(
        task_id="detect", python=DQ_PYTHON, python_callable=detect, expect_airflow=False,
        op_kwargs={"run_id": RUN_ID},
    )
    athena_task = ExternalPythonOperator(
        task_id="athena_checks", python=DQ_PYTHON, python_callable=athena_checks, expect_airflow=False,
        op_kwargs={"run_id": RUN_ID},
    )
    dbt_task = ExternalPythonOperator(
        task_id="dbt_run_test", python=DQ_PYTHON, python_callable=dbt_run_test, expect_airflow=False,
    )

    ingest_task >> profile_task >> detect_task >> athena_task >> dbt_task
