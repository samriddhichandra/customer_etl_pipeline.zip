"""
load.py
-------
LOAD stage: creates a small star-schema warehouse in SQLite and loads the
cleaned dataframes into it.

Supports two load modes, a standard ETL design choice:
  - full:        truncate and reload every table from scratch
  - incremental: upsert (INSERT OR REPLACE) by primary key, so re-running
                 the pipeline on new/changed source data doesn't duplicate
                 existing records
"""

import sqlite3
import logging

log = logging.getLogger("etl.load")

DDL = """
CREATE TABLE IF NOT EXISTS dim_customers (
    customer_id  INTEGER PRIMARY KEY,
    name         TEXT,
    email        TEXT,
    country      TEXT,
    signup_date  TEXT
);

CREATE TABLE IF NOT EXISTS dim_products (
    product_id   INTEGER PRIMARY KEY,
    product_name TEXT,
    category     TEXT,
    unit_price   REAL
);

CREATE TABLE IF NOT EXISTS fact_orders (
    order_id     INTEGER PRIMARY KEY,
    customer_id  INTEGER REFERENCES dim_customers(customer_id),
    product_id   INTEGER REFERENCES dim_products(product_id),
    order_date   TEXT,
    quantity     INTEGER,
    unit_price   REAL,
    total_amount REAL
);

CREATE INDEX IF NOT EXISTS idx_fact_orders_customer ON fact_orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_fact_orders_date ON fact_orders(order_date);
"""


def get_connection(db_path: str = "output/warehouse.db") -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.executescript(DDL)
    return conn


def _load_table(conn, df, table, pk_col, mode):
    cur = conn.cursor()
    if mode == "full":
        cur.execute(f"DELETE FROM {table}")
        log.info(f"[load:{table}] mode=full -> table truncated")

    cols = list(df.columns)
    placeholders = ", ".join(["?"] * len(cols))
    col_list = ", ".join(cols)
    sql = f"INSERT OR REPLACE INTO {table} ({col_list}) VALUES ({placeholders})"

    rows = [tuple(row) for row in df.itertuples(index=False, name=None)]
    cur.executemany(sql, rows)
    conn.commit()
    log.info(f"[load:{table}] mode={mode} -> upserted {len(rows)} rows")


def run_load(conn, customers, products, orders, mode="full"):
    customers = customers.copy()
    customers["signup_date"] = customers["signup_date"].dt.strftime("%Y-%m-%d")
    orders = orders.copy()
    orders["order_date"] = orders["order_date"].dt.strftime("%Y-%m-%d")

    _load_table(conn, products, "dim_products", "product_id", mode)
    _load_table(conn, customers, "dim_customers", "customer_id", mode)
    _load_table(conn, orders, "fact_orders", "order_id", mode)
