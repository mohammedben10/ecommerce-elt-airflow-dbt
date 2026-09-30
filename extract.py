import requests
import psycopg
import os
from dotenv import load_dotenv

load_dotenv()
DB_CONFIG = f"dbname=etl_platform user={os.getenv('DB_USER')} password={os.getenv('DB_PASSWORD')} host={os.getenv('DB_HOST')} port={os.getenv('DB_PORT')}"

# Extract
response = requests.get("https://fakestoreapi.com/products")
products = response.json()

# Transform + Load
with psycopg.connect(DB_CONFIG) as conn:
    with conn.cursor() as cur:
        for p in products:
            cur.execute(
                "INSERT INTO raw_products (id, title, price, category, rating_rate, rating_count) VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (id) DO NOTHING;",
                (p["id"], p["title"], p["price"], p["category"], p["rating"]["rate"], p["rating"]["count"])
            )
        conn.commit()

print("Loaded", len(products), "products")