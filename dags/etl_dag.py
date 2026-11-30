"""
Apache Airflow DAG: E-Commerce ELT Pipeline
===========================================
Orchestrates the end-to-end ELT flow:

1. extract_and_load : pull products from the FakeStore API and UPSERT them
                      into the warehouse `raw_products` table.
2. run_dbt          : execute the dbt project (`dbt run` + `dbt test`) to build
                      `staging_products` and the `category_summary` mart.
3. validate         : data-quality gate on the published mart.

The DAG is intentionally thin: all transformation logic lives in dbt, so it is
version-controlled, testable, and runnable outside Airflow.
"""

import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# Make the project root importable inside the Airflow container
sys.path.append("/opt/airflow/project")

DBT_DIR = "/opt/airflow/dbt"


def task_extract_and_load():
    """Extract products from the API and load them into `raw_products`."""
    from extract import extract_and_load

    count = extract_and_load()
    print(f"Airflow Task: ingested {count} records into raw_products.")


def task_validate_data():
    """Fail the run if the dbt mart is empty."""
    import psycopg

    from extract import get_db_config

    with psycopg.connect(get_db_config()) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM category_summary;")
            count = cur.fetchone()[0]

    if count == 0:
        raise ValueError("Data quality alert: category_summary is empty.")
    print(f"Airflow Task: data quality check passed — {count} categories.")


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "ecommerce_elt_pipeline",
    default_args=default_args,
    description="Extract → load → dbt transform → validate e-commerce analytics",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["elt", "ecommerce", "dbt", "airflow"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_and_load",
        python_callable=task_extract_and_load,
    )

    # All transformation logic is owned by dbt (models/staging + models/marts)
    dbt_task = BashOperator(
        task_id="run_dbt",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt run --profiles-dir . --project-dir . && "
            "dbt test --profiles-dir . --project-dir ."
        ),
        append_env=True,
    )

    validate_task = PythonOperator(
        task_id="validate_data_quality",
        python_callable=task_validate_data,
    )

    extract_task >> dbt_task >> validate_task
