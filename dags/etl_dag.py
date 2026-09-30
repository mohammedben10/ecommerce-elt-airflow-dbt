from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime
import sys
sys.path.append("/opt/airflow/project")

def run_extract():
    import requests, psycopg, os
    from dotenv import load_dotenv
    load_dotenv("/opt/airflow/project/.env")

    DB_CONFIG = f"dbname=etl_platform user={os.getenv('DB_USER')} password={os.getenv('DB_PASSWORD')} host={os.getenv('DB_HOST')} port={os.getenv('DB_PORT')}"

    response = requests.get("https://fakestoreapi.com/products")
    products = response.json()

    with psycopg.connect(DB_CONFIG) as conn:
        with conn.cursor() as cur:
            for p in products:
                cur.execute(
                    "INSERT INTO raw_products (id, title, price, category, rating_rate, rating_count) VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (id) DO NOTHING;",
                    (p["id"], p["title"], p["price"], p["category"], p["rating"]["rate"], p["rating"]["count"])
                )
            conn.commit()

with DAG(
    "etl_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
) as dag:
    extract = PythonOperator(task_id="extract", python_callable=run_extract)
    transform = BashOperator(
        task_id="run_dbt",
        bash_command="echo 'dbt run would execute here (dbt not installed in this container due to dependency weight)'"
    )

    extract >> transform