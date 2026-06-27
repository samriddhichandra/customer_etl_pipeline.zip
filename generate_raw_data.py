"""
generate_raw_data.py
---------------------
Generates synthetic, intentionally "messy" raw source data that mimics
what a real upstream system (CRM export, order DB dump, etc.) looks like:
inconsistent date formats, mixed casing, duplicate records, and missing
values. This is the RAW input the ETL pipeline will clean and load.

Run once to (re)create data/raw/*.csv
"""

import csv
import random
from datetime import datetime, timedelta

random.seed(42)

OUT_DIR = "data/raw"

COUNTRIES = ["india", "INDIA", "India", "usa", "USA", "United States", "uk", "UK", "germany", "Germany"]
CATEGORIES = ["electronics", "Electronics", "ELECTRONICS", "apparel", "Apparel", "home & kitchen", "Home & Kitchen", "books", "Books"]
DATE_FORMATS = ["%Y-%m-%d", "%d/%m/%Y", "%b %d, %Y", "%d-%m-%Y"]

FIRST_NAMES = ["Aarav", "Vivaan", "Ananya", "Diya", "Rohan", "Isha", "Kabir", "Meera", "Aditya", "Sneha",
               "Karan", "Priya", "Arjun", "Neha", "Yash", "Tanvi", "Dev", "Riya", "Sahil", "Pooja"]
LAST_NAMES = ["Sharma", "Verma", "Iyer", "Patel", "Singh", "Gupta", "Nair", "Reddy", "Mehta", "Kapoor"]

PRODUCT_NAMES = ["Wireless Mouse", "Bluetooth Speaker", "Cotton T-Shirt", "Yoga Mat", "Non-Stick Pan",
                  "Mystery Novel", "Running Shoes", "Desk Lamp", "Backpack", "Coffee Mug",
                  "Laptop Stand", "Denim Jacket", "Air Fryer", "Notebook Set", "Water Bottle"]


def random_date_str(start_year=2022, end_year=2025):
    start = datetime(start_year, 1, 1)
    end = datetime(end_year, 12, 31)
    d = start + timedelta(days=random.randint(0, (end - start).days))
    fmt = random.choice(DATE_FORMATS)
    return d.strftime(fmt), d  # return string + true datetime for downstream order-date logic


def gen_customers(n=500):
    rows = []
    for cid in range(1, n + 1):
        name = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
        # inject inconsistent casing / whitespace
        if random.random() < 0.3:
            name = name.upper()
        elif random.random() < 0.3:
            name = name.lower()
        if random.random() < 0.15:
            name = f"  {name}  "  # stray whitespace

        email = f"{name.strip().lower().replace(' ', '.')}{cid}@example.com"
        if random.random() < 0.05:
            email = ""  # missing email

        country = random.choice(COUNTRIES)
        signup_str, _ = random_date_str(2021, 2024)

        rows.append([cid, name, email, country, signup_str])

        # inject duplicate customer rows (stale re-export with slightly different casing)
        if random.random() < 0.08:
            dup = rows[-1].copy()
            dup[1] = dup[1].strip().title()
            rows.append(dup)

    with open(f"{OUT_DIR}/customers_raw.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["customer_id", "name", "email", "country", "signup_date"])
        w.writerows(rows)
    print(f"customers_raw.csv -> {len(rows)} rows (n={n} unique intended)")


def gen_products(n=120):
    rows = []
    for pid in range(1, n + 1):
        name = random.choice(PRODUCT_NAMES)
        category = random.choice(CATEGORIES)
        price = round(random.uniform(99, 4999), 2)
        rows.append([pid, name, category, price])
    with open(f"{OUT_DIR}/products_raw.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["product_id", "product_name", "category", "unit_price"])
        w.writerows(rows)
    print(f"products_raw.csv -> {len(rows)} rows")
    return rows


def gen_orders(products, n_customers=500, n=5000):
    rows = []
    for oid in range(1, n + 1):
        cid = random.randint(1, n_customers)
        product = random.choice(products)
        pid = product[0]
        order_str, _ = random_date_str(2023, 2025)
        qty = random.randint(1, 6)

        # inject data quality issues
        if random.random() < 0.04:
            qty = 0  # invalid quantity
        if random.random() < 0.03:
            qty = -1  # corrupt negative quantity
        if random.random() < 0.04:
            qty = ""  # missing quantity

        unit_price = product[3]
        if random.random() < 0.06:
            unit_price = ""  # missing price (needs to be backfilled from product master)

        rows.append([oid, cid, pid, order_str, qty, unit_price])

        # inject exact duplicate order rows (re-sent webhook / retry)
        if random.random() < 0.05:
            rows.append(rows[-1].copy())

    with open(f"{OUT_DIR}/orders_raw.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["order_id", "customer_id", "product_id", "order_date", "quantity", "unit_price"])
        w.writerows(rows)
    print(f"orders_raw.csv -> {len(rows)} rows")


if __name__ == "__main__":
    import os
    os.makedirs(OUT_DIR, exist_ok=True)
    gen_customers(500)
    products = gen_products(120)
    gen_orders(products, n_customers=500, n=5000)
    print("\nRaw data generation complete. Files written to data/raw/")
