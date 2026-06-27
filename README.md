# Customer Orders ETL Pipeline

[![Python](https://img.shields.io/badge/Python-3.9%2B-blue)](https://www.python.org/downloads/)
[![pandas](https://img.shields.io/badge/pandas-1.5%2B-green)](https://pandas.pydata.org/)
[![SQLite](https://img.shields.io/badge/SQLite-3-lightgrey)](https://www.sqlite.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

> A production-style, end-to-end ETL pipeline that ingests messy real-world CSV exports, cleans and validates the data through a structured transform stage, and loads it into a star-schema SQLite warehouse - ready for business analytics.

---

## Overview

This project demonstrates hands-on ETL engineering fundamentals using **Python**, **pandas**, and **SQLite**:

- **Extract** - faithfully read raw CSV files as-is, with zero cleaning at this stage (so issues are diagnosable later)
- **Transform** - handle every real-world data quality problem: inconsistent dates, mixed casing, duplicates, missing values, and invalid records - all logged and auditable
- **Load** - write the cleaned data into a normalized SQLite star schema, supporting both **full reload** and **incremental upsert** modes
- **Analyze** - run SQL analytical queries against the warehouse to answer real business questions

Every decision in the pipeline is logged with before/after row counts, so a run is never a black box.

## Features

- Faithful **Extract** stage - raw data is read losslessly with `dtype=str` to preserve upstream issues
- **Transform** stage with auditable data-quality decisions (dates, casing, deduplication, backfill, validation)
- **Load** stage with two modes: `full` (truncate & reload) and `incremental` (upsert by primary key)
- **Star-schema** SQLite warehouse (`dim_customers`, `dim_products`, `fact_orders`)
- **Analytics** module with real business queries (revenue by customer, monthly trends, category breakdown, AOV by country)
- Structured logging with before/after counts for every stage
- Synthetic data generator that intentionally produces messy, realistic raw data
- Pure Python, no external database required - runs anywhere SQLite does

## Project Structure

```
customer_etl_pipeline/
├── README.md                 # You are here
├── .gitignore                # Git ignore rules
├── requirements.txt          # Python dependencies
│
├── generate_raw_data.py      # Generates synthetic messy raw CSV data
│
├── data/
│   └── raw/                  # Raw source CSVs (regeneratable, gitignored)
│       ├── customers_raw.csv
│       ├── products_raw.csv
│       └── orders_raw.csv
│
├── etl/
│   ├── __init__.py
│   ├── extract.py            # EXTRACT stage - lossless CSV reader
│   ├── transform.py          # TRANSFORM stage - cleaning & validation
│   ├── load.py               # LOAD stage - SQLite star-schema writer
│   └── pipeline.py           # Orchestrator (CLI entry point)
│
├── output/
│   └── warehouse.db          # Generated SQLite warehouse (gitignored)
│
└── analytics_queries.py      # Business-intelligence queries against the warehouse
```

---

## Architecture & Data Flow

```
data/raw/*.csv
    |
    v
[extract.py]         read losslessly as strings
    |
    v
[transform.py]       clean, validate, deduplicate, backfill
    |
    v
[load.py]            write to SQLite star schema
    |
    v
output/warehouse.db
    |
    v
[analytics_queries.py]   answer business questions
```

**Schema:** `dim_customers` + `dim_products` -> `fact_orders`

---

## Database Schema

### Star Schema (SQLite)

```sql
-- Dimension: customers
CREATE TABLE IF NOT EXISTS dim_customers (
    customer_id  INTEGER PRIMARY KEY,
    name         TEXT,
    email        TEXT,
    country      TEXT,
    signup_date  TEXT   -- ISO-8601 (YYYY-MM-DD)
);

-- Dimension: products
CREATE TABLE IF NOT EXISTS dim_products (
    product_id   INTEGER PRIMARY KEY,
    product_name TEXT,
    category     TEXT,
    unit_price   REAL
);

-- Fact: orders
CREATE TABLE IF NOT EXISTS fact_orders (
    order_id     INTEGER PRIMARY KEY,
    customer_id  INTEGER REFERENCES dim_customers(customer_id),
    product_id   INTEGER REFERENCES dim_products(product_id),
    order_date   TEXT,   -- ISO-8601 (YYYY-MM-DD)
    quantity     INTEGER,
    unit_price   REAL,
    total_amount REAL    -- quantity * unit_price
);

CREATE INDEX IF NOT EXISTS idx_fact_orders_customer ON fact_orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_fact_orders_date     ON fact_orders(order_date);
```

---

## Data Dictionaries

### Raw Source Data

| Table | Column | Type | Notes |
|-------|--------|------|-------|
| `customers_raw.csv` | `customer_id` | int | Unique identifier (intended) |
| | `name` | str | May have inconsistent casing / stray whitespace |
| | `email` | str | May be blank |
| | `country` | str | Variants: `india`, `INDIA`, `USA`, `United States`, etc. |
| | `signup_date` | str | Mixed formats: `YYYY-MM-DD`, `DD/MM/YYYY`, `MMM DD, YYYY`, `DD-MM-YYYY` |
| `products_raw.csv` | `product_id` | int | Unique identifier |
| | `product_name` | str | Clean |
| | `category` | str | Variants: `electronics`, `Electronics`, `home & kitchen` |
| | `unit_price` | str/numeric | Read as string initially |
| `orders_raw.csv` | `order_id` | int | Unique identifier (intended) |
| | `customer_id` | int | FK to customers |
| | `product_id` | int | FK to products |
| | `order_date` | str | Mixed date formats |
| | `quantity` | str/numeric | Can be blank, zero, or negative |
| | `unit_price` | str/numeric | Can be blank (needs backfill) |

### Warehouse Data

| Table | Column | Type | Transformed Notes |
|-------|--------|------|-------------------|
| `dim_customers` | `customer_id` | INTEGER PK | Int, deduplicated (keep latest signup) |
| | `name` | TEXT | `str.strip().str.title()` |
| | `email` | TEXT | Lower-cased, stripped |
| | `country` | TEXT | Normalized via lookup map |
| | `signup_date` | TEXT | Canonical `YYYY-MM-DD` |
| `dim_products` | `product_id` | INTEGER PK | Int |
| | `product_name` | TEXT | Clean |
| | `category` | TEXT | `str.strip().str.title()` |
| | `unit_price` | REAL | Numeric |
| `fact_orders` | `order_id` | INTEGER PK | Int |
| | `customer_id` | INTEGER FK | References `dim_customers` |
| | `product_id` | INTEGER FK | References `dim_products` |
| | `order_date` | TEXT | Canonical `YYYY-MM-DD` |
| | `quantity` | INTEGER | Positive int only (invalid rows dropped) |
| | `unit_price` | REAL | Backfilled from `dim_products` if missing |
| | `total_amount` | REAL | `quantity * unit_price`, rounded to 2 decimals |

---

## Raw Source Data & Intentional Mess

`generate_raw_data.py` simulates a real upstream export by injecting the following issues into the raw CSVs:

- **Inconsistent date formats** (`2023-01-15`, `15/01/2023`, `Jan 15, 2023`, `28-06-2021`)
- **Mixed casing / whitespace** (`" diya sharma "`, `ANANYA PATEL`, `aditya sharma`)
- **Duplicate customer rows** (stale re-exports with slightly different casing)
- **Duplicate order rows** (re-sent webhooks / retries)
- **Missing emails** (~5% of customers)
- **Missing / invalid quantities** (blank, zero, negative)
- **Missing unit prices on orders** (~6%, backfilled from product master)
- **Country variants** (`india`, `INDIA`, `India`, `usa`, `United States`, `uk`, `Germany`)

This ensures the transform stage has real data-quality work to do and the pipeline run is auditable.

---

## Data Quality Handling

The transform stage handles all issues explicitly and logs every decision:

| Issue | Detection | Handling |
|-------|-----------|----------|
| Inconsistent date formats | Tried against known format list | Parsed to canonical `YYYY-MM-DD`; unparseable -> `NaT` |
| Inconsistent casing / whitespace | `str.strip()`, `str.title()` | Standardized |
| Mixed country naming | `COUNTRY_MAP` lookup | Normalized to canonical names |
| Duplicate customers (stale re-export) | `drop_duplicates` on `customer_id` | Keep most recent `signup_date` |
| Duplicate orders (exact dupes) | `drop_duplicates` on all columns | Dropped |
| Missing `unit_price` on orders | `isna()` after coercion | Backfilled from `dim_products.unit_price` by `product_id` |
| Invalid `quantity` (blank, <= 0) | `isna()` or `<= 0` | Row dropped |
| Unresolvable orders (bad date or still-missing price) | `isna()` on `order_date` or `unit_price` | Row dropped |

---

## Analytics Queries

`analytics_queries.py` ships with four pre-built business-analytics queries:

1. **Top 10 customers by total revenue**
2. **Monthly revenue trend**
3. **Revenue by product category**
4. **Average order value (AOV) by country**

Run `python analytics_queries.py` after completing the ETL to see results in the terminal.

---

## Prerequisites

- **Python** 3.9 or higher
- **pip** (for installing dependencies)
- No external database required - **SQLite** is included in the Python standard library

---

## Installation

```bash
# 1. Clone the repository (or download and extract the source)
git clone https://github.com/<your-username>/customer_etl_pipeline.git
cd customer_etl_pipeline

# 2. Create and activate a virtual environment (recommended)
python -m venv venv

# Windows
venv\Scripts\activate

# macOS / Linux
source venv/bin/activate

# 3. Install dependencies
pip install -r requirements.txt
```

---

## Running the Pipeline

### Quick Start

```bash
# Generate raw, messy source data
python generate_raw_data.py

# Run the full ETL pipeline
python etl/pipeline.py --mode full

# Run analytics against the warehouse
python analytics_queries.py
```

### Step-by-Step

#### 1. Generate Raw Data

`generate_raw_data.py` creates three CSV files under `data/raw/` with intentionally messy data:

```bash
python generate_raw_data.py
# Output:
# customers_raw.csv -> 577 rows (n=500 unique intended)
# products_raw.csv -> 120 rows
# orders_raw.csv -> 5330 rows
```

#### 2. Run ETL

```bash
# Full mode: truncate all tables and reload from scratch
python etl/pipeline.py --mode full

# Incremental mode: upsert by primary key (safe to re-run on new/changed data)
python etl/pipeline.py --mode incremental
```

You can also override the raw data directory and database path:

```bash
python etl/pipeline.py --mode full --raw-dir ./my_custom_raw --db-path ./my_warehouse.db
```

#### 3. Run Analytics

```bash
python analytics_queries.py
```

---

## CLI Reference

### `etl/pipeline.py`

| Argument | Choices / Default | Description |
|----------|-------------------|-------------|
| `--mode` | `full`, `incremental` *(default: `full`)* | `full` = truncate & reload; `incremental` = upsert by primary key |
| `--raw-dir` | `data/raw` | Path to directory containing the three raw CSV files |
| `--db-path` | `output/warehouse.db` | Path to the SQLite database file |

**Examples:**

```bash
# Default full reload
python etl/pipeline.py

# Explicit full reload
python etl/pipeline.py --mode full --raw-dir data/raw --db-path output/warehouse.db

# Incremental load of new/changed data
python etl/pipeline.py --mode incremental
```

---

## Sample Run Output

```
=== ETL run started (mode=full) ===
[customers] in=537 -> deduped=500 (removed 37 duplicate rows, 30 missing emails flagged)
[products]  in=120 -> cleaned=120
[orders]    in=5252 -> exact_dupes_removed=252 -> invalid_qty_dropped=512 ->
            price_backfilled=317 -> unresolvable_dropped=0 -> clean_out=4488
[load:dim_products] mode=full -> table truncated
[load:dim_products] mode=full -> upserted 120 rows
[load:dim_customers] mode=full -> table truncated
[load:dim_customers] mode=full -> upserted 500 rows
[load:fact_orders] mode=full -> table truncated
[load:fact_orders] mode=full -> upserted 4488 rows
=== ETL run summary ===
  customers loaded : 500
  products loaded  : 120
  orders loaded    : 4488
  total runtime    : 0.98s
=== ETL run complete -> output/warehouse.db ===
```

---

## Module Breakdown

| File | Purpose | Key Exports |
|------|---------|-------------|
| `generate_raw_data.py` | Generates synthetic messy raw data | `gen_customers()`, `gen_products()`, `gen_orders()` |
| `etl/extract.py` | Reads raw CSVs losslessly as strings | `extract_csv()`, `extract_all()` |
| `etl/transform.py` | Cleans, validates, deduplicates, backfills | `run_transform()`, `transform_customers()`, `transform_products()`, `transform_orders()` |
| `etl/load.py` | Creates tables and loads cleaned data | `get_connection()`, `run_load()` |
| `etl/pipeline.py` | Orchestrates ETL stages with logging | `main()` |
| `analytics_queries.py` | Runs analytical SQL queries | `main()` |

---

## Configuration & Environment

The pipeline is configured primarily through CLI arguments. All paths are relative to the project root by default.

### Key Paths

| Path | Purpose | Gitignored? |
|------|---------|-------------|
| `data/raw/` | Raw CSV inputs | No (can be regenerated, but small) |
| `output/warehouse.db` | SQLite warehouse output | **Yes** |
| `etl/__pycache__/` | Python bytecode cache | **Yes** |

### Defaults

- Raw data directory: `data/raw`
- Database path: `output/warehouse.db`

### Extending the Pipeline

To add a new entity (e.g., `dim_suppliers`):

1. Add `suppliers_raw.csv` to `data/raw/`
2. Update `etl/extract.py` -> `extract_all()`
3. Add `transform_suppliers()` in `etl/transform.py`
4. Add DDL and load logic for `dim_suppliers` in `etl/load.py`
5. Update `etl/pipeline.py` to pass the new dataframe through

---

## Testing & Verification

1. Regenerate raw data to ensure a clean baseline:
   ```bash
   python generate_raw_data.py
   ```

2. Run the full ETL pipeline:
   ```bash
   python etl/pipeline.py --mode full
   ```

3. Verify the warehouse was created and populated:
   ```bash
   python analytics_queries.py
   ```

4. Check the log output - every stage should print before/after row counts.

---

## Prerequisites

- **Python** 3.9 or higher
- **pip** (for installing dependencies)
- No external database required - **SQLite** is included in the Python standard library

---

## Installation

```bash
# 1. Create and activate a virtual environment (recommended)
python -m venv venv

# Windows
venv\Scripts\activate

# macOS / Linux
source venv/bin/activate

# 2. Install dependencies
pip install -r requirements.txt
```

---

## Troubleshooting

| Problem | Likely Cause | Fix |
|---------|--------------|-----|
| `FileNotFoundError: data/raw/customers_raw.csv` | Raw data not generated | Run `python generate_raw_data.py` first |
| `ModuleNotFoundError: No module named 'pandas'` | Dependencies not installed | `pip install -r requirements.txt` |
| `sqlite3.OperationalError: unable to open database file` | `output/` directory missing | `mkdir output` or ensure path exists |
| Dates showing as `NaT` in warehouse | Unparseable date format not in `DATE_FORMATS` list | Extend `DATE_FORMATS` in `transform.py` |
| Duplicate key errors in incremental mode | Source file contains row with existing PK that also changed | Incremental mode is an upsert; this is expected behavior |
| Slow performance on very large files | pandas in-memory approach | Consider `pyspark` or chunked reading with `chunksize` |

---

## Possible Extensions

- Swap SQLite for PostgreSQL / MySQL - schema is already vanilla SQL with standard DDL
- Add `pyspark` transforms for larger-than-memory data volumes
- Orchestrate with Airflow / Prefect / cron instead of a manual CLI run
- Add data-quality checks with Great Expectations or custom assertions
- Expose warehouse via a REST API (FastAPI / Flask) for self-service analytics
- Add CI/CD with GitHub Actions to run tests and lint on every PR
- Add unit tests for each transform function covering edge cases
- Add dbt models on top of the warehouse for modeled, tested analytics tables
- Add Docker support for reproducible environments
- Add a web dashboard (Streamlit / Dash) for non-technical stakeholders

---

## Tech Stack

| Component | Technology |
|-----------|------------|
| Language | Python 3.9+ |
| Data processing | pandas |
| Database | SQLite 3 |
| Analytics | pandas + raw SQL |
| Logging | Python `logging` (stdlib) |
| CLI | `argparse` (stdlib) |

---

## Contributing

Contributions are welcome! To get started:

1. Fork the repository
2. Create a feature branch: `git checkout -b feature/my-new-feature`
3. Make your changes and add tests if applicable
4. Ensure the pipeline runs cleanly: `python generate_raw_data.py && python etl/pipeline.py --mode full`
5. Commit with a clear message: `git commit -m "feat: add my new feature"`
6. Push to your fork and open a Pull Request

**Code style:** Follow PEP 8. Run `flake8` or `ruff` if available.

---

## License

This project is licensed under the **MIT License**. See the [LICENSE](LICENSE) file for details.

---

## Author

Built with care as a hands-on ETL engineering portfolio piece.

If you found this useful, feel free to star the repo or reach out!
