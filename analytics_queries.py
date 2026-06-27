"""
analytics_queries.py
---------------------
Runs a handful of analytical SQL queries against the warehouse built by
the ETL pipeline. This is the "so what" layer -- proving the cleaned,
modeled data actually answers business questions.

Usage:
    python3 analytics_queries.py
"""

import sqlite3
import pandas as pd

DB_PATH = "output/warehouse.db"

QUERIES = {
    "Top 10 customers by total revenue": """
        SELECT c.customer_id, c.name, c.country,
               ROUND(SUM(f.total_amount), 2) AS total_revenue,
               COUNT(*) AS num_orders
        FROM fact_orders f
        JOIN dim_customers c ON c.customer_id = f.customer_id
        GROUP BY c.customer_id
        ORDER BY total_revenue DESC
        LIMIT 10;
    """,

    "Monthly revenue trend": """
        SELECT strftime('%Y-%m', order_date) AS month,
               ROUND(SUM(total_amount), 2) AS revenue,
               COUNT(*) AS orders
        FROM fact_orders
        GROUP BY month
        ORDER BY month;
    """,

    "Revenue by product category": """
        SELECT p.category,
               ROUND(SUM(f.total_amount), 2) AS revenue,
               COUNT(*) AS orders
        FROM fact_orders f
        JOIN dim_products p ON p.product_id = f.product_id
        GROUP BY p.category
        ORDER BY revenue DESC;
    """,

    "Average order value by country": """
        SELECT c.country,
               ROUND(AVG(f.total_amount), 2) AS avg_order_value,
               COUNT(*) AS orders
        FROM fact_orders f
        JOIN dim_customers c ON c.customer_id = f.customer_id
        GROUP BY c.country
        ORDER BY avg_order_value DESC;
    """,
}


def main():
    conn = sqlite3.connect(DB_PATH)
    for title, sql in QUERIES.items():
        print(f"\n=== {title} ===")
        df = pd.read_sql_query(sql, conn)
        print(df.to_string(index=False))
    conn.close()


if __name__ == "__main__":
    main()
