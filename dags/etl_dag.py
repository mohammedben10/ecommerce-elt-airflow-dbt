"""
Apache Airflow DAG: E-Commerce ELT Pipeline
===========================================
Orchestrates:
1. Extract & Load: Ingest products from FakeStore API into raw_products
2. Transform: Build staging_products view and aggregate category_summary
3. Validate: Data quality check ensuring transformed tables contain records
"""

from datetime import datetime, timedelta
import os
import sys
from airflow import DAG
from airflow.operators.python import PythonOperator

# Ensure project root is available to import pipeline logic
sys.path.append("/opt/airflow/project")


def task_extract_and_load():
    """Extract products from API and load into raw_products table."""
    from extract import extract_and_load
    count = extract_and_load()
    print(f"Airflow Task: Ingested {count} records into raw_products.")


def task_run_transform():
    """Execute SQL transformations for staging and category analytics."""
    import psycopg
    from extract import get_db_config

    with psycopg.connect(get_db_config()) as conn:
        with conn.cursor() as cur:
            # 1. Staging model
            cur.execute("""
                CREATE OR REPLACE VIEW staging_products AS
                SELECT
                    id,
                    title,
                    price,
                    category,
                    rating_rate,
                    rating_count
                FROM raw_products
                WHERE price > 0;
            """)

            # 2. Category summary model
            cur.execute("""
                DROP TABLE IF EXISTS category_summary CASCADE;
                CREATE TABLE category_summary AS
                SELECT
                    category,
                    AVG(price) AS avg_price,
                    COUNT(*) AS product_count
                FROM staging_products
                GROUP BY category;
            """)
            conn.commit()

    print("Airflow Task: Transformed staging_products and category_summary successfully.")


def task_validate_data():
    """Perform a data quality check on the final analytics table."""
    import psycopg
    from extract import get_db_config

    with psycopg.connect(get_db_config()) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM category_summary;")
            count = cur.fetchone()[0]
            if count == 0:
                raise ValueError("Data Quality Alert: category_summary is empty!")
            print(f"Airflow Task: Data quality check passed. Found {count} categories.")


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
    description="Automated ELT pipeline for e-commerce catalog ingestion and analytics",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["elt", "ecommerce", "dbt", "fastapi"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_and_load",
        python_callable=task_extract_and_load,
    )

    transform_task = PythonOperator(
        task_id="transform_analytics",
        python_callable=task_run_transform,
    )

    validate_task = PythonOperator(
        task_id="validate_data_quality",
        python_callable=task_validate_data,
    )

    extract_task >> transform_task >> validate_task