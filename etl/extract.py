"""
extract.py
----------
EXTRACT stage: reads raw source files exactly as they arrive from the
upstream system. No cleaning happens here — extract should be a faithful,
lossless read of the source so problems are diagnosable later.
"""

import pandas as pd
import logging

log = logging.getLogger("etl.extract")


def extract_csv(path: str) -> pd.DataFrame:
    log.info(f"Extracting from {path}")
    df = pd.read_csv(path, dtype=str)  # read everything as string first; typing happens in transform
    log.info(f"  -> {len(df)} raw rows, {len(df.columns)} columns")
    return df


def extract_all(raw_dir: str = "data/raw"):
    customers = extract_csv(f"{raw_dir}/customers_raw.csv")
    products = extract_csv(f"{raw_dir}/products_raw.csv")
    orders = extract_csv(f"{raw_dir}/orders_raw.csv")
    return customers, products, orders
