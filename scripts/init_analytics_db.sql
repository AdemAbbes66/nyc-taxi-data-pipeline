-- Create the analytics database used by the gold-layer load step.
-- This script runs automatically on first Postgres startup because
-- docker-compose mounts it into /docker-entrypoint-initdb.d/.

CREATE DATABASE analytics_db;
GRANT ALL PRIVILEGES ON DATABASE analytics_db TO airflow;
