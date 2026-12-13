-- Run these in Athena after selecting etl_portfolio_db.
-- Replace the bucket/database names if your SAM deployment uses different values.

-- Raw baseline table (create once with the AWS console Athena editor)
CREATE EXTERNAL TABLE IF NOT EXISTS raw_orders (
  order_id string,
  customer_id string,
  amount double,
  quantity int,
  status string,
  order_date string
)
PARTITIONED BY (year string, month string)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
LOCATION 's3://YOUR-DATA-BUCKET/raw_benchmark/year=2026/'
TBLPROPERTIES ('skip.header.line.count'='1');

MSCK REPAIR TABLE raw_orders;

-- 1) Full raw CSV scan
SELECT count(*) AS raw_rows
FROM raw_orders
WHERE year = '2026' AND month = '11';

-- 2) Equivalent clean Parquet scan
SELECT count(*) AS clean_rows
FROM clean_orders
WHERE year = '2026' AND month = '11';

-- 3) Revenue scan in raw data
SELECT
  status,
  count(*) AS orders,
  round(sum(amount), 2) AS gross_amount
FROM raw_orders
WHERE year = '2026' AND month = '11'
GROUP BY status
ORDER BY gross_amount DESC;

-- 4) Revenue scan in clean Parquet data
SELECT
  status,
  count(*) AS orders,
  round(sum(amount), 2) AS gross_amount
FROM clean_orders
WHERE year = '2026' AND month = '11'
GROUP BY status
ORDER BY gross_amount DESC;

-- 5) Validate duplicate elimination
SELECT
  count(*) AS rows,
  count(DISTINCT order_id) AS unique_order_ids
FROM clean_orders
WHERE year = '2026' AND month = '11';
