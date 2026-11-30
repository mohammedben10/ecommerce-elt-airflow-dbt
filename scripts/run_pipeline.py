"""
Standalone 1-Command Pipeline Runner
====================================
Runs the complete ELT pipeline locally without needing Docker/Airflow:
1. Extract from FakeStore API
2. Load into PostgreSQL raw_products (UPSERT)
3. Transform into staging_products and category_summary
4. Print validation summary
"""

import os
import subprocess
import sys
import psycopg
from dotenv import load_dotenv

load_dotenv()

# Add project root to sys.path so extract.py can be imported
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from extract import extract_and_load, get_db_config


def run_sql_transforms():
    """
    Execute transformations directly in PostgreSQL.
    Matches the models defined in dbt (staging_products and category_summary).
    """
    print("[*] Running SQL transformations (staging & marts)...")
    db_config = get_db_config()

    with psycopg.connect(db_config) as conn:
        with conn.cursor() as cur:
            # 1. Staging model (view)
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

            # 2. Category summary model (table/materialized view)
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

    print("[✓] Transformed models created: staging_products, category_summary.")


def print_summary():
    """Display final pipeline metrics in the terminal."""
    db_config = get_db_config()
    with psycopg.connect(db_config) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT category, ROUND(avg_price::numeric, 2), product_count FROM category_summary ORDER BY product_count DESC;")
            rows = cur.fetchall()

            print("\n" + "=" * 50)
            print("         PIPELINE RUN SUMMARY")
            print("=" * 50)
            print(f"{'Category':<25} | {'Avg Price ($)':<12} | {'Count'}")
            print("-" * 50)
            for cat, avg_p, count in rows:
                print(f"{cat:<25} | ${avg_p:<11} | {count}")
            print("=" * 50)


def main():
    print("\n🚀 Starting E-Commerce ELT Pipeline...")
    try:
        # Step 1: Extract & Load
        total_extracted = extract_and_load()

        # Step 2: Transform (attempt dbt if installed, fallback to direct SQL)
        dbt_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "dbt"))
        dbt_ran = False
        try:
            res = subprocess.run(
                ["dbt", "run", "--project-dir", dbt_dir, "--profiles-dir", dbt_dir],
                capture_output=True,
                text=True,
                timeout=120,
            )
            if res.returncode == 0:
                print("[✓] dbt transformations completed successfully.")
                dbt_ran = True
        except (FileNotFoundError, subprocess.TimeoutExpired):
            pass

        if not dbt_ran:
            run_sql_transforms()

        # Step 3: Display results
        print_summary()
        print("\n✨ Pipeline run complete! Start the API with: uvicorn api:app --reload")

    except Exception as e:
        print(f"\n❌ Pipeline failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
