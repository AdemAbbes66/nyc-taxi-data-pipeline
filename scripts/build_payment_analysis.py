"""Build payment_analysis gold table from silver, using DuckDB."""
import duckdb

duckdb.sql("""
    COPY (
        SELECT
            payment_type,
            COUNT(*) AS total_trips,
            ROUND(SUM(total_amount), 2) AS total_amount,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS share_of_trips_pct
        FROM 'data/silver/**/*.parquet'
        GROUP BY payment_type
        ORDER BY total_trips DESC
    )
    TO 'data/gold/payment_analysis/part-000.parquet'
    (FORMAT PARQUET)
""")

print("payment_analysis written successfully")