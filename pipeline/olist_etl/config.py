"""Settings and connections shared by all pipeline steps."""
import os
import time

import psycopg2
import redis

DATA_DIR = os.getenv("DATA_DIR", "/opt/pipeline/data")
RAW_DIR = os.path.join(DATA_DIR, "raw")          # original Olist CSV files (source system)
LANDING_DIR = os.path.join(DATA_DIR, "landing")  # raw layer: one folder per delivered batch
STATE_DIR = os.path.join(DATA_DIR, "state")      # replay position (for restart without gaps)
CHAOS_DIR = os.path.join(DATA_DIR, "chaos")      # flag files to provoke failures in the demo

PG_DSN = os.getenv("PG_DSN", "host=postgres port=5432 dbname=olist user=olist password=olist")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

ORDER_STATUSES = {"created", "approved", "invoiced", "processing", "shipped",
                  "delivered", "canceled", "unavailable"}

FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "categories": "product_category_name_translation.csv",
}


def raw_file(key: str) -> str:
    return os.path.join(RAW_DIR, FILES[key])


def pg_connect(retries: int = 30):
    for attempt in range(retries):
        try:
            return psycopg2.connect(PG_DSN)
        except psycopg2.OperationalError:
            print(f"PostgreSQL not ready ({attempt + 1}/{retries}) ...", flush=True)
            time.sleep(2)
    raise RuntimeError("PostgreSQL not reachable")


def redis_connect():
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    r.ping()
    return r


def chaos(flag: str) -> bool:
    """True if the flag file data/chaos/<flag> exists (used to provoke failures in the demo)."""
    return os.path.exists(os.path.join(CHAOS_DIR, flag))