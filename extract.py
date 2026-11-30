import os
import requests
import psycopg
from psycopg.conninfo import make_conninfo
from dotenv import load_dotenv

load_dotenv()


def get_db_config() -> str:
    """Build PostgreSQL connection string from environment variables."""
    db_name = os.getenv("DB_NAME", "etl_platform")
    db_user = os.getenv("DB_USER", "postgres")
    db_password = os.getenv("DB_PASSWORD", "")
    db_host = os.getenv("DB_HOST", "localhost")
    db_port = os.getenv("DB_PORT", "5432")
    db_sslmode = os.getenv("DB_SSLMODE", "prefer")

    return make_conninfo(
        dbname=db_name,
        user=db_user,
        password=db_password,
        host=db_host,
        port=db_port,
        sslmode=db_sslmode,
    )


def init_raw_table(conn) -> None:
    """Ensure the target raw_products table exists before loading."""
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS raw_products (
                id INT PRIMARY KEY,
                title TEXT NOT NULL,
                price NUMERIC(10, 2) NOT NULL,
                category VARCHAR(100),
                rating_rate NUMERIC(3, 2),
                rating_count INT,
                loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
    conn.commit()


def extract_and_load(api_url: str = "https://fakestoreapi.com/products") -> int:
    """
    1. Extract: Fetch product JSON from FakeStore API.
    2. Load: Insert or update records in the raw_products table (idempotent UPSERT).
    """
    print(f"[*] Extracting data from {api_url}...")
    response = requests.get(api_url, timeout=10)
    response.raise_for_status()
    products = response.json()
    print(f"[+] Extracted {len(products)} products from API.")

    db_config = get_db_config()
    with psycopg.connect(db_config) as conn:
        init_raw_table(conn)
        with conn.cursor() as cur:
            for p in products:
                cur.execute(
                    """
                    INSERT INTO raw_products (id, title, price, category, rating_rate, rating_count)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (id) DO UPDATE SET
                        title = EXCLUDED.title,
                        price = EXCLUDED.price,
                        category = EXCLUDED.category,
                        rating_rate = EXCLUDED.rating_rate,
                        rating_count = EXCLUDED.rating_count;
                    """,
                    (
                        p["id"],
                        p["title"],
                        p["price"],
                        p["category"],
                        p.get("rating", {}).get("rate", 0.0),
                        p.get("rating", {}).get("count", 0),
                    ),
                )
            conn.commit()

    print(f"[✓] Successfully loaded {len(products)} products into raw_products.")
    return len(products)


if __name__ == "__main__":
    extract_and_load()