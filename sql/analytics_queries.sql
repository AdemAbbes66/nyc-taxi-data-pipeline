-- =====================================================================
-- analytics_queries.sql
-- ---------------------------------------------------------------------
-- Business questions answered against the gold tables in PostgreSQL.
-- Run with:  psql -h localhost -U airflow -d analytics_db -f analytics_queries.sql
-- =====================================================================

-- ---------------------------------------------------------------------
-- 1. Revenue overview
-- ---------------------------------------------------------------------

-- Q1: Total revenue, total trips, average fare across the whole window.
SELECT
    SUM(total_trips)                          AS total_trips,
    ROUND(SUM(total_revenue)::numeric, 2)     AS total_revenue,
    ROUND(SUM(total_revenue) / NULLIF(SUM(total_trips), 0), 2) AS avg_revenue_per_trip
FROM daily_revenue;

-- Q2: Top 10 highest-revenue days.
SELECT date, total_trips, total_revenue
FROM   daily_revenue
ORDER  BY total_revenue DESC
LIMIT  10;

-- Q3: Weekly revenue trend.
SELECT
    DATE_TRUNC('week', date)::date AS week_start,
    SUM(total_trips)               AS trips,
    ROUND(SUM(total_revenue)::numeric, 2) AS revenue
FROM   daily_revenue
GROUP  BY 1
ORDER  BY 1;


-- ---------------------------------------------------------------------
-- 2. Peak hour analysis
-- ---------------------------------------------------------------------

-- Q4: When does the city actually move? Trips by hour with running share.
SELECT
    hour,
    num_trips,
    ROUND(100.0 * num_trips / SUM(num_trips) OVER (), 2) AS pct_of_total_trips,
    avg_fare
FROM   peak_hours
ORDER  BY hour;

-- Q5: Top 5 busiest hours.
SELECT hour, num_trips, avg_fare
FROM   peak_hours
ORDER  BY num_trips DESC
LIMIT  5;


-- ---------------------------------------------------------------------
-- 3. Vendor performance
-- ---------------------------------------------------------------------

-- Q6: Vendor leaderboard.
SELECT
    vendor_id,
    total_trips,
    total_revenue,
    avg_fare,
    avg_distance,
    ROUND(100.0 * total_revenue / SUM(total_revenue) OVER (), 2) AS revenue_share_pct
FROM   vendor_performance
ORDER  BY total_revenue DESC;


-- ---------------------------------------------------------------------
-- 4. Payment mix
-- ---------------------------------------------------------------------

-- Q7: How do riders pay?
SELECT
    payment_type_name,
    total_trips,
    total_amount,
    share_of_trips_pct
FROM   payment_analysis
ORDER  BY total_trips DESC;

-- Q8: Cash vs card revenue.
SELECT
    CASE WHEN payment_type_name = 'credit_card' THEN 'card' ELSE 'other' END AS bucket,
    SUM(total_trips)  AS trips,
    SUM(total_amount) AS revenue
FROM   payment_analysis
GROUP  BY 1;


-- ---------------------------------------------------------------------
-- 5. Cross-table analysis (joins daily + peak)
-- ---------------------------------------------------------------------

-- Q9: Day of week revenue pattern.
SELECT
    TO_CHAR(date, 'Day')              AS day_of_week,
    EXTRACT(DOW FROM date)::int       AS dow,
    ROUND(AVG(total_revenue)::numeric, 2)  AS avg_daily_revenue,
    ROUND(AVG(total_trips)::numeric, 0)    AS avg_daily_trips
FROM   daily_revenue
GROUP  BY 1, 2
ORDER  BY dow;
