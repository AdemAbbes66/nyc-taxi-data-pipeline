# NYC Taxi Data Lake Pipeline

A production-style Big Data engineering project that ingests, cleans, and transforms NYC TLC taxi trip data into analytics-ready tables using **PySpark**, **Airflow**, **PostgreSQL**, and **Docker**.

## Architecture

```
NYC TLC Parquet files (raw, monthly)
        ↓  download_data
   /data/raw  (bronze layer - immutable raw)
        ↓  validate_raw_data
        ↓  clean_with_spark  (PySpark)
   /data/silver  (cleaned, typed, deduped trips)
        ↓  create_gold_tables  (PySpark + SQL)
   /data/gold  (business aggregates)
        ↓  load_to_database
   PostgreSQL  (analytics_db)
        ↓  run_quality_checks
   Dashboards / ad-hoc SQL
```

## What this project demonstrates

- **Data ingestion** from a real public source (NYC TLC monthly Parquet files)
- **Medallion architecture** (bronze → silver → gold)
- **PySpark transformations** on a multi-GB dataset
- **Pipeline orchestration** with Airflow (DAG with retries, deps, schedule)
- **Data quality** checks with Great Expectations-style assertions
- **SQL analytics** on the gold layer
- **Containerized** stack with `docker-compose`

## Tech stack

| Layer            | Tool                         |
|------------------|------------------------------|
| Language         | Python 3.10                  |
| Compute          | PySpark 3.5                  |
| Orchestration    | Apache Airflow 2.9           |
| Storage          | Parquet (file system)        |
| Warehouse        | PostgreSQL 16                |
| Container        | Docker + docker-compose      |
| Data quality     | Custom checks (PySpark + Pandas) |

## Dataset

NYC Taxi & Limousine Commission (TLC) Trip Record Data.
The pipeline targets the **Yellow Taxi** monthly Parquet files published at
`https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_YYYY-MM.parquet`.

Each monthly file contains ~3M trips and ~50MB compressed Parquet.

## Repository structure

```
nyc-taxi-data-pipeline/
├── dags/
│   └── taxi_pipeline_dag.py        # Airflow DAG, end-to-end
├── spark_jobs/
│   ├── clean_trips.py              # raw → silver cleaning
│   └── create_gold_tables.py       # silver → gold aggregates
├── sql/
│   └── analytics_queries.sql       # business questions on gold layer
├── data_quality/
│   └── checks.py                   # row-count, null, range, freshness checks
├── scripts/
│   └── download_data.py            # downloads N months of raw parquet
├── config/
│   └── pipeline_config.yaml        # months to ingest, paths, DB conn
├── data/
│   ├── raw/                        # bronze (immutable downloads)
│   ├── silver/                     # cleaned typed parquet
│   └── gold/                       # business tables (parquet + loaded to PG)
├── docker-compose.yml              # airflow + postgres + spark stack
├── Dockerfile                      # extends airflow image with PySpark
├── requirements.txt
├── .gitignore
├── README.md
└── screenshots/
    ├── airflow_dag.png
    ├── database_tables.png
    └── dashboard.png
```

## Quickstart

```bash
# 1. clone & enter
git clone https://github.com/<you>/nyc-taxi-data-pipeline.git
cd nyc-taxi-data-pipeline

# 2. boot the stack
docker-compose up -d --build

# 3. open Airflow UI
open http://localhost:8080         # user: airflow / pass: airflow

# 4. unpause the DAG `nyc_taxi_pipeline` and trigger a manual run
```

Or run any single step standalone (without Airflow), useful when developing:

```bash
# download 3 months
python scripts/download_data.py --months 2024-01 2024-02 2024-03

# clean
spark-submit spark_jobs/clean_trips.py \
    --input data/raw \
    --output data/silver

# build gold tables
spark-submit spark_jobs/create_gold_tables.py \
    --input data/silver \
    --output data/gold

# run data quality checks
python data_quality/checks.py --layer silver
```

## Gold tables produced

| Table                | Grain              | Columns                                                              |
|----------------------|--------------------|----------------------------------------------------------------------|
| `daily_revenue`      | one row per day    | `date, total_trips, total_revenue, avg_trip_distance, avg_fare`      |
| `peak_hours`         | one row per hour   | `hour, num_trips, avg_fare, avg_passengers`                          |
| `vendor_performance` | one row per vendor | `vendor_id, total_trips, total_revenue, avg_distance, avg_fare`      |
| `payment_analysis`   | one row per type   | `payment_type, total_trips, total_amount, share_of_trips_pct`        |

## Data quality rules applied to silver layer

- `fare_amount > 0`
- `trip_distance > 0`
- `passenger_count` between 1 and 8
- `tpep_pickup_datetime <= tpep_dropoff_datetime`
- `tpep_pickup_datetime` within the month being processed (catches schema drift)
- no duplicates on `(vendor_id, tpep_pickup_datetime, tpep_dropoff_datetime, fare_amount)`

## Why this project

It mirrors the day-1 work of a junior data engineer: pull a real dataset that doesn't fit in memory, build a medallion lake, schedule it, validate it, and make the output queryable. Every file in this repo is a piece of evidence that you can do that loop end-to-end.

## License

MIT
