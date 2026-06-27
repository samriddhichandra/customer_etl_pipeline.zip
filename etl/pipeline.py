"""
pipeline.py
-----------
Orchestrates the full ETL run: extract -> transform -> load, with
structured logging and a final summary report.

Usage:
    python3 pipeline.py --mode full
    python3 pipeline.py --mode incremental
"""

import argparse
import logging
import time
import sys
import os

sys.path.insert(0, os.path.dirname(__file__))

from extract import extract_all
from transform import run_transform
from load import get_connection, run_load

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)-14s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("etl.pipeline")


def main():
    parser = argparse.ArgumentParser(description="Customer/Orders ETL Pipeline")
    parser.add_argument("--mode", choices=["full", "incremental"], default="full",
                         help="full = truncate & reload; incremental = upsert by primary key")
    parser.add_argument("--raw-dir", default="data/raw")
    parser.add_argument("--db-path", default="output/warehouse.db")
    args = parser.parse_args()

    t0 = time.time()
    log.info(f"=== ETL run started (mode={args.mode}) ===")

    # EXTRACT
    customers_raw, products_raw, orders_raw = extract_all(args.raw_dir)

    # TRANSFORM
    customers, products, orders = run_transform(customers_raw, products_raw, orders_raw)

    # LOAD
    conn = get_connection(args.db_path)
    run_load(conn, customers, products, orders, mode=args.mode)
    conn.close()

    elapsed = time.time() - t0
    log.info("=== ETL run summary ===")
    log.info(f"  customers loaded : {len(customers)}")
    log.info(f"  products loaded  : {len(products)}")
    log.info(f"  orders loaded    : {len(orders)}")
    log.info(f"  total runtime    : {elapsed:.2f}s")
    log.info(f"=== ETL run complete -> {args.db_path} ===")


if __name__ == "__main__":
    main()
