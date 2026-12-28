"""Initial load of master data (products, sellers, categories, geodata, calendar).

These tables change rarely, so they are loaded once as a full load.
Orders, items, payments, reviews and customers arrive incrementally via the replay.
"""
import pandas as pd

from .config import pg_connect, raw_file
from .db import insert, reject, scalar, upsert

BRAZIL_LAT = (-34.0, 6.0)
BRAZIL_LNG = (-74.0, -34.0)


def _log(cur, table, read, loaded, rejected, note=""):
    cur.execute(
        "INSERT INTO etl.master_loads (table_name, rows_read, rows_loaded, rows_rejected, note) "
        "VALUES (%s,%s,%s,%s,%s) ON CONFLICT (table_name) DO UPDATE SET rows_read=EXCLUDED.rows_read, "
        "rows_loaded=EXCLUDED.rows_loaded, rows_rejected=EXCLUDED.rows_rejected, note=EXCLUDED.note, "
        "loaded_at=now()", (table, read, loaded, rejected, note))
    print(f"  {table:<11} read={read:>9,} loaded={loaded:>7,} rejected={rejected:>5,} {note}", flush=True)


def build_dim_date(cur, start="2016-01-01", end="2019-12-31"):
    d = pd.DataFrame({"date": pd.date_range(start, end, freq="D")})
    d["date_key"] = d["date"].dt.strftime("%Y%m%d").astype(int)
    d["year"] = d["date"].dt.year
    d["quarter"] = d["date"].dt.quarter
    d["month"] = d["date"].dt.month
    d["month_name"] = d["date"].dt.strftime("%B")
    d["weekday"] = d["date"].dt.weekday + 1
    d["is_weekend"] = d["weekday"] >= 6
    d["date"] = d["date"].dt.date
    insert(cur, "mart.dim_date", ["date_key", "date", "year", "quarter", "month", "month_name",
                                  "weekday", "is_weekend"], d)
    return len(d)


def load_master_data(force: bool = False):
    conn = pg_connect()
    cur = conn.cursor()
    if not force and scalar(cur, "SELECT COUNT(*) FROM mart.dim_product") > 0:
        print("master data already loaded - skipped (idempotent)", flush=True)
        conn.close()
        return {"skipped": True}

    print("loading master data ...", flush=True)

    # categories: translation table + categories that exist in products but have no translation
    cats = pd.read_csv(raw_file("categories"), encoding="utf-8-sig")
    products = pd.read_csv(raw_file("products"), encoding="utf-8-sig")
    missing = sorted(set(products["product_category_name"].dropna()) - set(cats["product_category_name"]))
    cats = cats.rename(columns={"product_category_name": "category_name",
                                "product_category_name_english": "category_name_en"})
    cats = pd.concat([cats, pd.DataFrame({"category_name": missing, "category_name_en": missing})])
    upsert(cur, "staging.categories", ["category_name", "category_name_en"], cats, ["category_name"])
    _log(cur, "categories", len(cats) - len(missing), len(cats), 0,
         f"{len(missing)} without translation, Portuguese name kept: {', '.join(missing)}")

    # products
    p = products.rename(columns={"product_category_name": "category_name", "product_weight_g": "weight_g",
                                 "product_length_cm": "length_cm", "product_height_cm": "height_cm",
                                 "product_width_cm": "width_cm", "product_photos_qty": "photos_qty"})
    bad = p[p["product_id"].isna() | (p["weight_g"] < 0)]
    rej = reject(cur, None, "products", bad, "missing product_id or negative weight")
    p = p.drop(bad.index).drop_duplicates("product_id")
    p["photos_qty"] = p["photos_qty"].astype("Int64")
    cols = ["product_id", "category_name", "weight_g", "length_cm", "height_cm", "width_cm", "photos_qty"]
    upsert(cur, "staging.products", cols, p, ["product_id"])
    no_cat = int(p["category_name"].isna().sum())
    _log(cur, "products", len(products), len(p), rej, f"{no_cat} without category -> 'unknown'")

    # sellers
    s = pd.read_csv(raw_file("sellers"), dtype=str).rename(columns={
        "seller_zip_code_prefix": "zip_code_prefix", "seller_city": "city", "seller_state": "state"})
    bad = s[s["seller_id"].isna() | (s["state"].str.len() != 2)]
    rej = reject(cur, None, "sellers", bad, "missing seller_id or invalid state")
    s2 = s.drop(bad.index).drop_duplicates("seller_id")
    upsert(cur, "staging.sellers", ["seller_id", "zip_code_prefix", "city", "state"], s2, ["seller_id"])
    _log(cur, "sellers", len(s), len(s2), rej)

    # geolocation: many rows per zip prefix -> one row per prefix, outliers outside Brazil rejected
    g = pd.read_csv(raw_file("geolocation"), dtype={"geolocation_zip_code_prefix": str})
    outside = g[~g["geolocation_lat"].between(*BRAZIL_LAT) | ~g["geolocation_lng"].between(*BRAZIL_LNG)]
    rej = reject(cur, None, "geolocation", outside, "coordinates outside Brazil")
    geo = (g.drop(outside.index).groupby("geolocation_zip_code_prefix")
           .agg(lat=("geolocation_lat", "mean"), lng=("geolocation_lng", "mean"),
                city=("geolocation_city", "first"), state=("geolocation_state", "first"))
           .reset_index().rename(columns={"geolocation_zip_code_prefix": "zip_code_prefix"}))
    upsert(cur, "staging.geo_zip", ["zip_code_prefix", "lat", "lng", "city", "state"], geo, ["zip_code_prefix"])
    _log(cur, "geo_zip", len(g), len(geo), rej, "aggregated to one row per zip prefix")

    # dimensions
    n_dates = build_dim_date(cur)
    cur.execute("""
        INSERT INTO mart.dim_product (product_id, category, weight_g)
        SELECT p.product_id, COALESCE(c.category_name_en, 'unknown'), p.weight_g
        FROM staging.products p LEFT JOIN staging.categories c ON c.category_name = p.category_name
        ON CONFLICT (product_id) DO UPDATE SET category = EXCLUDED.category, weight_g = EXCLUDED.weight_g
    """)
    cur.execute("""
        INSERT INTO mart.dim_seller (seller_id, city, state)
        SELECT seller_id, city, state FROM staging.sellers
        ON CONFLICT (seller_id) DO UPDATE SET city = EXCLUDED.city, state = EXCLUDED.state
    """)
    _log(cur, "dim_date", n_dates, n_dates, 0, "calendar 2016-2019")
    conn.commit()
    conn.close()
    return {"skipped": False}


if __name__ == "__main__":
    load_master_data(force=True)