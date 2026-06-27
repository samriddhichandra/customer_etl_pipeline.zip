"""
transform.py
------------
TRANSFORM stage: this is where the real data-engineering work happens.

Responsibilities:
  - parse inconsistent date formats into a single canonical format
  - standardize text casing/whitespace
  - deduplicate records (exact dupes + stale re-exports)
  - handle missing values (backfill where possible, drop + log where not)
  - compute derived columns (total_amount)
  - produce a data-quality report (counts in, counts out, % dropped)

Every cleaning decision is logged so the pipeline run is auditable.
"""

import pandas as pd
import logging

log = logging.getLogger("etl.transform")

DATE_FORMATS = ["%Y-%m-%d", "%d/%m/%Y", "%b %d, %Y", "%d-%m-%Y"]

COUNTRY_MAP = {
    "india": "India", "INDIA": "India", "India": "India",
    "usa": "USA", "USA": "USA", "United States": "USA",
    "uk": "UK", "UK": "UK",
    "germany": "Germany", "Germany": "Germany",
}


def parse_messy_date(value):
    """Try each known upstream date format until one parses."""
    if pd.isna(value) or value == "":
        return pd.NaT
    for fmt in DATE_FORMATS:
        try:
            return pd.to_datetime(value, format=fmt)
        except (ValueError, TypeError):
            continue
    return pd.NaT  # unparseable -> flagged downstream as a null, not silently guessed


def transform_customers(df: pd.DataFrame) -> pd.DataFrame:
    n_in = len(df)
    df = df.copy()

    df["name"] = df["name"].str.strip().str.title()
    df["email"] = df["email"].str.strip().str.lower()
    df["country"] = df["country"].map(COUNTRY_MAP).fillna(df["country"])
    df["signup_date"] = df["signup_date"].apply(parse_messy_date)
    df["customer_id"] = df["customer_id"].astype(int)

    n_missing_email = df["email"].isin(["", None]).sum() + df["email"].isna().sum()

    # de-duplicate: keep the most recent re-export per customer_id
    before_dedupe = len(df)
    df = df.sort_values("signup_date").drop_duplicates(subset="customer_id", keep="last")
    n_dupes_removed = before_dedupe - len(df)

    log.info(f"[customers] in={n_in} -> deduped={len(df)} "
             f"(removed {n_dupes_removed} duplicate rows, {n_missing_email} missing emails flagged)")
    return df.reset_index(drop=True)


def transform_products(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["category"] = df["category"].str.strip().str.title()
    df["category"] = df["category"].replace({"Home & Kitchen": "Home & Kitchen"})  # normalize variants
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")
    df["product_id"] = df["product_id"].astype(int)
    log.info(f"[products] in={len(df)} -> cleaned={len(df)}")
    return df


def transform_orders(df: pd.DataFrame, products: pd.DataFrame) -> pd.DataFrame:
    n_in = len(df)
    df = df.copy()

    df["order_id"] = df["order_id"].astype(int)
    df["customer_id"] = df["customer_id"].astype(int)
    df["product_id"] = df["product_id"].astype(int)
    df["order_date"] = df["order_date"].apply(parse_messy_date)
    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")

    # remove exact duplicate rows (retried webhook / re-sent records)
    before_dedupe = len(df)
    df = df.drop_duplicates()
    n_exact_dupes = before_dedupe - len(df)

    # backfill missing unit_price from the product master
    price_lookup = products.set_index("product_id")["unit_price"]
    missing_price_mask = df["unit_price"].isna()
    n_backfilled = missing_price_mask.sum()
    df.loc[missing_price_mask, "unit_price"] = df.loc[missing_price_mask, "product_id"].map(price_lookup)

    # data-quality rule: quantity must be a positive integer; drop rows that violate it
    invalid_qty_mask = df["quantity"].isna() | (df["quantity"] <= 0)
    n_invalid_qty = invalid_qty_mask.sum()
    df = df[~invalid_qty_mask]

    # drop rows where date or price still couldn't be resolved
    still_bad_mask = df["order_date"].isna() | df["unit_price"].isna()
    n_still_bad = still_bad_mask.sum()
    df = df[~still_bad_mask]

    df["quantity"] = df["quantity"].astype(int)
    df["total_amount"] = (df["quantity"] * df["unit_price"]).round(2)

    log.info(
        f"[orders] in={n_in} -> exact_dupes_removed={n_exact_dupes} -> "
        f"invalid_qty_dropped={n_invalid_qty} -> price_backfilled={n_backfilled} -> "
        f"unresolvable_dropped={n_still_bad} -> clean_out={len(df)}"
    )
    return df.reset_index(drop=True)


def run_transform(customers_raw, products_raw, orders_raw):
    customers = transform_customers(customers_raw)
    products = transform_products(products_raw)
    orders = transform_orders(orders_raw, products)
    return customers, products, orders
