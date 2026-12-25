-- Real-Time Order Analytics: Kafka -> Flink SQL -> CSV files
-- Run from the Flink folder:  ./bin/sql-client.sh -f /path/to/flink-order-analytics/sql/flink_jobs.sql

SET 'execution.checkpointing.interval' = '10s';   -- save state and Kafka offsets every 10 seconds
SET 'parallelism.default' = '1';

-- 1. Source: the Kafka topic, read as a table
CREATE TABLE orders (
  order_id   STRING,
  user_id    INT,
  category   STRING,
  amount     DOUBLE,
  order_time TIMESTAMP(3),
  WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND   -- wait up to 5 seconds for late orders
) WITH (
  'connector' = 'kafka',
  'topic' = 'orders',
  'properties.bootstrap.servers' = 'localhost:9092',
  'properties.group.id' = 'flink-orders',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

-- 2. Sinks: CSV folders. The rolling-policy lines finish a file about every minute (the default is 30 minutes)
CREATE TABLE category_revenue (
  category STRING, window_start TIMESTAMP(3), window_end TIMESTAMP(3), revenue DOUBLE, orders BIGINT
) WITH (
  'connector' = 'filesystem',
  'path' = 'file:///tmp/flink/category_revenue',
  'format' = 'csv',
  'sink.rolling-policy.rollover-interval' = '1 min',
  'sink.rolling-policy.check-interval' = '10 s'
);

CREATE TABLE high_value_alerts (
  order_id STRING, user_id INT, category STRING, amount DOUBLE, order_time TIMESTAMP(3)
) WITH (
  'connector' = 'filesystem',
  'path' = 'file:///tmp/flink/high_value_alerts',
  'format' = 'csv',
  'sink.rolling-policy.rollover-interval' = '1 min',
  'sink.rolling-policy.check-interval' = '10 s'
);

-- 3. Job 1: revenue and order count per category, every 1 minute
INSERT INTO category_revenue
SELECT category, window_start, window_end, ROUND(SUM(amount), 2), COUNT(*)
FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(order_time), INTERVAL '1' MINUTE))
GROUP BY category, window_start, window_end;

-- 4. Job 2: flag high-value orders as they arrive
INSERT INTO high_value_alerts
SELECT order_id, user_id, category, amount, order_time
FROM orders
WHERE amount > 15000;
