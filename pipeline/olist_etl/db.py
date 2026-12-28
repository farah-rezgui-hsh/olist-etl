"""Small helpers for loading pandas DataFrames into PostgreSQL."""
import json

import pandas as pd
from psycopg2.extras import execute_values


def to_rows(df: pd.DataFrame, columns):
    clean = df[columns].astype(object).where(pd.notnull(df[columns]), None)
    return [tuple(r) for r in clean.itertuples(index=False, name=None)]


def insert(cur, table, columns, df, conflict="DO NOTHING", conflict_cols=None):
    """INSERT ... ON CONFLICT. Returns the number of rows sent."""
    if df.empty:
        return 0
    target = f"({', '.join(conflict_cols)})" if conflict_cols else ""
    sql = (f"INSERT INTO {table} ({', '.join(columns)}) VALUES %s "
           f"ON CONFLICT {target} {conflict}")
    execute_values(cur, sql, to_rows(df, columns), page_size=5000)
    return len(df)


def upsert(cur, table, columns, df, key_cols):
    """Insert or update by natural key -> running a load twice gives the same result."""
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c not in key_cols)
    return insert(cur, table, columns, df, conflict=f"DO UPDATE SET {updates}", conflict_cols=key_cols)


def reject(cur, batch_id, source, rows: pd.DataFrame, reason: str) -> int:
    """Write rejected rows to the quarantine table instead of dropping them silently."""
    if rows.empty:
        return 0
    clean = rows.astype(object).where(pd.notnull(rows), None)   # NaN is not valid JSON
    values = [(batch_id, source, reason, json.dumps(r, default=str, ensure_ascii=False))
              for r in clean.to_dict(orient="records")]
    execute_values(cur, "INSERT INTO quality.rejected_rows (batch_id, source, reason, raw_data) VALUES %s",
                   values)
    return len(values)


def scalar(cur, sql, params=None):
    cur.execute(sql, params)
    row = cur.fetchone()
    return row[0] if row else None