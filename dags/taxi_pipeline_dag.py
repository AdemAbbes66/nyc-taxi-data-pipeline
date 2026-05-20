"""
taxi_pipeline_dag.py
--------------------
End-to-end Airflow DAG for the NYC Taxi data pipeline.

Schedule:  monthly on the 5th of each month at 02:00 UTC (TLC publishes
           the previous month a few days into the new month).
Owner:     data-eng
Tasks:
   download_data
        -> validate_raw_data
        -> clean_with_spark
        -> create_gold_tables
        -> load_to_database
        -> run_quality_checks
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# ----------------------------------------------------------------------
# Config
# ----------------------------------------------------------------------
PROJECT_ROOT = Path("/opt/airflow/project")  # mounted in docker-compose
RAW_DIR = PROJECT_ROOT / "data" / "raw"
SILVER_DIR = PROJECT_ROOT / "data" / "silver"
GOLD_DIR = PROJECT_ROOT / "data" / "gold"

# By default ingest the most recent 3 complete months. In production you'd
# pull this from a Variable or compute from execution_date.
MONTHS_TO_INGEST = ["2024-01", "2024-02", "2024-03"]

default_args = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


# ----------------------------------------------------------------------
# Python callables
# ----------------------------------------------------------------------
def validate_raw_data(**_) -> None:
    """Ensure every expected monthly file actually arrived on disk."""
    missing = []
    for m in MONTHS_TO_INGEST:
        f = RAW_DIR / f"yellow_tripdata_{m}.parquet"
        if not f.exists() or f.stat().st_size < 1_000_000:  # < 1 MB looks wrong
            missing.append(str(f))
    if missing:
        raise FileNotFoundError(f"raw files missing or too small: {missing}")


def load_to_postgres(**_) -> None:
    """Read each gold parquet folder and write to PostgreSQL via SQLAlchemy."""
    import pandas as pd
    from sqlalchemy import create_engine

    engine = create_engine(
        "postgresql+psycopg2://airflow:airflow@postgres:5432/analytics_db"
    )

    for table_name in [
        "daily_revenue",
        "peak_hours",
        "vendor_performance",
        "payment_analysis",
    ]:
        df = pd.read_parquet(GOLD_DIR / table_name)
        df.to_sql(
            table_name,
            engine,
            schema="public",
            if_exists="replace",
            index=False,
            method="multi",
            chunksize=5_000,
        )


def run_quality_checks(**_) -> None:
    """Lightweight post-load checks against the warehouse."""
    from sqlalchemy import create_engine, text

    engine = create_engine(
        "postgresql+psycopg2://airflow:airflow@postgres:5432/analytics_db"
    )
    with engine.connect() as conn:
        # 1. every gold table is non-empty
        for table in [
            "daily_revenue",
            "peak_hours",
            "vendor_performance",
            "payment_analysis",
        ]:
            count = conn.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar()
            if not count:
                raise ValueError(f"gold table {table!r} is empty")

        # 2. peak_hours must cover all 24 hours
        hours = conn.execute(text("SELECT COUNT(DISTINCT hour) FROM peak_hours")).scalar()
        if hours != 24:
            raise ValueError(f"peak_hours covers {hours} hours, expected 24")

        # 3. daily_revenue should have no negative revenue
        neg = conn.execute(
            text("SELECT COUNT(*) FROM daily_revenue WHERE total_revenue < 0")
        ).scalar()
        if neg:
            raise ValueError(f"{neg} rows in daily_revenue have negative revenue")


# ----------------------------------------------------------------------
# DAG
# ----------------------------------------------------------------------
with DAG(
    dag_id="nyc_taxi_pipeline",
    description="Bronze -> silver -> gold NYC TLC taxi pipeline",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="0 2 5 * *",   # 02:00 on the 5th of every month
    catchup=False,
    max_active_runs=1,
    tags=["nyc-taxi", "spark", "etl"],
) as dag:

    download = BashOperator(
        task_id="download_data",
        bash_command=(
            f"python {PROJECT_ROOT}/scripts/download_data.py "
            f"--months {' '.join(MONTHS_TO_INGEST)} "
            f"--out {RAW_DIR}"
        ),
    )

    validate = PythonOperator(
        task_id="validate_raw_data",
        python_callable=validate_raw_data,
    )

    clean = BashOperator(
        task_id="clean_with_spark",
        bash_command=(
            f"spark-submit {PROJECT_ROOT}/spark_jobs/clean_trips.py "
            f"--input {RAW_DIR} --output {SILVER_DIR}"
        ),
    )

    gold = BashOperator(
        task_id="create_gold_tables",
        bash_command=(
            f"spark-submit {PROJECT_ROOT}/spark_jobs/create_gold_tables.py "
            f"--input {SILVER_DIR} --output {GOLD_DIR}"
        ),
    )

    load = PythonOperator(
        task_id="load_to_database",
        python_callable=load_to_postgres,
    )

    checks = PythonOperator(
        task_id="run_quality_checks",
        python_callable=run_quality_checks,
    )

    download >> validate >> clean >> gold >> load >> checks
