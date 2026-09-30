import os
import psycopg
from dotenv import load_dotenv
from fastapi import FastAPI

load_dotenv()
DB_CONFIG = f"dbname=etl_platform user={os.getenv('DB_USER')} password={os.getenv('DB_PASSWORD')} host={os.getenv('DB_HOST')} port={os.getenv('DB_PORT')}"

app = FastAPI()

@app.get("/health")
def health():
    return {"status": "ok"}

@app.get("/category-summary")
def category_summary():
    with psycopg.connect(DB_CONFIG) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM category_summary;")
            return cur.fetchall()