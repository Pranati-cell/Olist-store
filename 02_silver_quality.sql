-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 02 Silver: clean and standardise, then check quality
-- MAGIC **Concept (medallion, Silver):** typed, de-duplicated, consistent tables. Problem rows are **kept and classified**, never silently deleted.
-- MAGIC
-- MAGIC | Table | Problem | Decision (SQL feature used) |
-- MAGIC |---|---|---|
-- MAGIC | all | everything is text | `try_cast(... AS TIMESTAMP / DOUBLE / INT)`: bad values become NULL instead of failing |
-- MAGIC | orders | null delivery dates | keep, classify with `CASE` in `delivery_record_status` |
-- MAGIC | reviews | several per order | keep the latest with `row_number() OVER (PARTITION BY order_id ...)` |
-- MAGIC | geolocation | about 1M rows, exact duplicates | `SELECT DISTINCT`, then one centroid per zip prefix with `avg()` and `mode()` |
-- MAGIC | products | missing and Portuguese categories | `LEFT JOIN` the translation table, `coalesce(..., 'unknown')` |
-- MAGIC | customers, sellers | messy city text | `lower(trim())` |
-- MAGIC
-- MAGIC **Output tables:** `silver_orders`, `silver_items`, `silver_payments`, `silver_reviews`, `silver_customers`, `silver_sellers`, `silver_geo_zip`, `silver_products`

-- COMMAND ----------

USE CATALOG workspace;
CREATE SCHEMA IF NOT EXISTS olist;
USE SCHEMA olist;

-- COMMAND ----------

CREATE OR REPLACE TABLE silver_orders AS
SELECT order_id, customer_id, order_status,
  try_cast(order_purchase_timestamp AS TIMESTAMP)      AS order_purchase_timestamp,
  try_cast(order_approved_at AS TIMESTAMP)             AS order_approved_at,
  try_cast(order_delivered_carrier_date AS TIMESTAMP)  AS order_delivered_carrier_date,
  try_cast(order_delivered_customer_date AS TIMESTAMP) AS order_delivered_customer_date,
  try_cast(order_estimated_delivery_date AS TIMESTAMP) AS order_estimated_delivery_date,
  CASE WHEN try_cast(order_delivered_customer_date AS TIMESTAMP) IS NOT NULL THEN 'delivered_with_date'
       WHEN order_status IN ('canceled', 'unavailable') THEN 'cancelled_or_unavailable'
       WHEN order_status = 'delivered' THEN 'delivered_but_no_date'
       ELSE 'in_progress' END AS delivery_record_status
FROM bronze_orders;

-- COMMAND ----------

CREATE OR REPLACE TABLE silver_items AS
SELECT order_id, try_cast(order_item_id AS INT) AS order_item_id, product_id, seller_id,
  try_cast(shipping_limit_date AS TIMESTAMP) AS shipping_limit_date,
  try_cast(price AS DOUBLE) AS price, try_cast(freight_value AS DOUBLE) AS freight_value
FROM bronze_items;

-- COMMAND ----------

CREATE OR REPLACE TABLE silver_payments AS
SELECT order_id, try_cast(payment_sequential AS INT) AS payment_sequential, payment_type,
  try_cast(payment_installments AS INT) AS payment_installments, try_cast(payment_value AS DOUBLE) AS payment_value
FROM bronze_payments;

-- COMMAND ----------

-- One review per order: the latest answer wins
CREATE OR REPLACE TABLE silver_reviews AS
SELECT order_id, review_score, review_score <= 2 AS is_negative, review_comment_message IS NOT NULL AS has_comment
FROM (
  SELECT order_id, try_cast(review_score AS INT) AS review_score, review_comment_message,
    row_number() OVER (PARTITION BY order_id
                       ORDER BY try_cast(review_answer_timestamp AS TIMESTAMP) DESC NULLS LAST, review_id DESC) AS rn
  FROM bronze_reviews
) WHERE rn = 1;

-- COMMAND ----------

-- Geolocation: drop exact duplicates, then one centroid per zip prefix
CREATE OR REPLACE TABLE silver_geo_zip AS
SELECT geolocation_zip_code_prefix AS zip_prefix, avg(lat) AS lat, avg(lng) AS lng, mode(geolocation_state) AS geo_state
FROM (
  SELECT DISTINCT geolocation_zip_code_prefix,
         try_cast(geolocation_lat AS DOUBLE) AS lat, try_cast(geolocation_lng AS DOUBLE) AS lng, geolocation_state
  FROM bronze_geo
)
GROUP BY geolocation_zip_code_prefix;

-- COMMAND ----------

CREATE OR REPLACE TABLE silver_customers AS
SELECT c.customer_id, c.customer_unique_id, c.customer_zip_code_prefix AS zip_prefix,
  lower(trim(c.customer_city)) AS customer_city, c.customer_state, g.lat, g.lng
FROM bronze_customers c LEFT JOIN silver_geo_zip g ON c.customer_zip_code_prefix = g.zip_prefix;

-- COMMAND ----------

CREATE OR REPLACE TABLE silver_sellers AS
SELECT s.seller_id, s.seller_zip_code_prefix AS zip_prefix,
  lower(trim(s.seller_city)) AS seller_city, s.seller_state, g.lat, g.lng
FROM bronze_sellers s LEFT JOIN silver_geo_zip g ON s.seller_zip_code_prefix = g.zip_prefix;

-- COMMAND ----------

CREATE OR REPLACE TABLE silver_products AS
SELECT p.product_id,
  coalesce(t.product_category_name_english, p.product_category_name, 'unknown') AS category,
  try_cast(p.product_name_lenght AS DOUBLE)        AS product_name_length,
  try_cast(p.product_description_lenght AS DOUBLE) AS product_description_length,
  try_cast(p.product_photos_qty AS DOUBLE)         AS product_photos_qty,
  try_cast(p.product_weight_g AS DOUBLE)           AS product_weight_g,
  try_cast(p.product_length_cm AS DOUBLE) * try_cast(p.product_height_cm AS DOUBLE) * try_cast(p.product_width_cm AS DOUBLE) AS product_volume_cm3
FROM bronze_products p LEFT JOIN bronze_cat_tr t ON p.product_category_name = t.product_category_name;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Quality checks (Bronze to Silver)
-- MAGIC Row counts in vs out, duplicate keys, nulls, business rules, orphan foreign keys. Every result is a row in `quality_log`.
-- MAGIC **PASS** = rule holds. **FLAG** = known data issue, kept and reported. **FAIL** = pipeline problem.

-- COMMAND ----------

INSERT INTO quality_log
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'orders' AS table_name, 'row count unchanged from Bronze' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_orders) = (SELECT count(*) FROM bronze_orders)) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('bronze=', (SELECT count(*) FROM bronze_orders), ' silver=', (SELECT count(*) FROM silver_orders)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'items' AS table_name, 'row count unchanged from Bronze' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_items) = (SELECT count(*) FROM bronze_items)) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('bronze=', (SELECT count(*) FROM bronze_items), ' silver=', (SELECT count(*) FROM silver_items)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'payments' AS table_name, 'row count unchanged from Bronze' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_payments) = (SELECT count(*) FROM bronze_payments)) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('bronze=', (SELECT count(*) FROM bronze_payments), ' silver=', (SELECT count(*) FROM silver_payments)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'customers' AS table_name, 'row count unchanged from Bronze' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_customers) = (SELECT count(*) FROM bronze_customers)) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('bronze=', (SELECT count(*) FROM bronze_customers), ' silver=', (SELECT count(*) FROM silver_customers)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'sellers' AS table_name, 'row count unchanged from Bronze' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_sellers) = (SELECT count(*) FROM bronze_sellers)) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('bronze=', (SELECT count(*) FROM bronze_sellers), ' silver=', (SELECT count(*) FROM silver_sellers)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'products' AS table_name, 'row count unchanged from Bronze' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_products) = (SELECT count(*) FROM bronze_products)) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('bronze=', (SELECT count(*) FROM bronze_products), ' silver=', (SELECT count(*) FROM silver_products)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'reviews' AS table_name, 'one review per order after dedupe' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_reviews) = (SELECT count(DISTINCT order_id) FROM silver_reviews)) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat((SELECT count(*) FROM bronze_reviews), ' -> ', (SELECT count(*) FROM silver_reviews)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'geo_zip' AS table_name, 'one row per zip prefix' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_geo_zip) = (SELECT count(DISTINCT zip_prefix) FROM silver_geo_zip)) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat((SELECT count(*) FROM bronze_geo), ' raw -> ', (SELECT count(*) FROM silver_geo_zip), ' zip prefixes') AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'orders' AS table_name, 'no duplicate key order_id' AS check_name, CASE WHEN ((SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT order_id FROM silver_orders)) FROM silver_orders) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('duplicates=', (SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT order_id FROM silver_orders)) FROM silver_orders)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'items' AS table_name, 'no duplicate key order_id+order_item_id' AS check_name, CASE WHEN ((SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT order_id, order_item_id FROM silver_items)) FROM silver_items) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('duplicates=', (SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT order_id, order_item_id FROM silver_items)) FROM silver_items)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'customers' AS table_name, 'no duplicate key customer_id' AS check_name, CASE WHEN ((SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT customer_id FROM silver_customers)) FROM silver_customers) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('duplicates=', (SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT customer_id FROM silver_customers)) FROM silver_customers)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'sellers' AS table_name, 'no duplicate key seller_id' AS check_name, CASE WHEN ((SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT seller_id FROM silver_sellers)) FROM silver_sellers) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('duplicates=', (SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT seller_id FROM silver_sellers)) FROM silver_sellers)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'products' AS table_name, 'no duplicate key product_id' AS check_name, CASE WHEN ((SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT product_id FROM silver_products)) FROM silver_products) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('duplicates=', (SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT product_id FROM silver_products)) FROM silver_products)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'payments' AS table_name, 'no duplicate key order_id+payment_sequential' AS check_name, CASE WHEN ((SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT order_id, payment_sequential FROM silver_payments)) FROM silver_payments) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('duplicates=', (SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT order_id, payment_sequential FROM silver_payments)) FROM silver_payments)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'orders' AS table_name, 'no nulls in order_id' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_orders WHERE order_id IS NULL) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_orders WHERE order_id IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'orders' AS table_name, 'no nulls in customer_id' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_orders WHERE customer_id IS NULL) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_orders WHERE customer_id IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'orders' AS table_name, 'no nulls in order_purchase_timestamp' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_orders WHERE order_purchase_timestamp IS NULL) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_orders WHERE order_purchase_timestamp IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'orders' AS table_name, 'no nulls in order_estimated_delivery_date' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_orders WHERE order_estimated_delivery_date IS NULL) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_orders WHERE order_estimated_delivery_date IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'items' AS table_name, 'no nulls in order_id' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_items WHERE order_id IS NULL) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_items WHERE order_id IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'items' AS table_name, 'no nulls in product_id' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_items WHERE product_id IS NULL) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_items WHERE product_id IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'items' AS table_name, 'no nulls in seller_id' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_items WHERE seller_id IS NULL) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_items WHERE seller_id IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'items' AS table_name, 'no nulls in price' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_items WHERE price IS NULL) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_items WHERE price IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'customers' AS table_name, 'no nulls in customer_id' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_customers WHERE customer_id IS NULL) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_customers WHERE customer_id IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'customers' AS table_name, 'no nulls in customer_unique_id' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_customers WHERE customer_unique_id IS NULL) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_customers WHERE customer_unique_id IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'customers' AS table_name, 'no nulls in customer_state' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_customers WHERE customer_state IS NULL) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_customers WHERE customer_state IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'sellers' AS table_name, 'no nulls in seller_id' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_sellers WHERE seller_id IS NULL) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_sellers WHERE seller_id IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'sellers' AS table_name, 'no nulls in seller_state' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_sellers WHERE seller_state IS NULL) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_sellers WHERE seller_state IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'orders' AS table_name, 'null count of order_approved_at (informational, kept)' AS check_name, CASE WHEN (true) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_orders WHERE order_approved_at IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'orders' AS table_name, 'null count of order_delivered_carrier_date (informational, kept)' AS check_name, CASE WHEN (true) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_orders WHERE order_delivered_carrier_date IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'orders' AS table_name, 'null count of order_delivered_customer_date (informational, kept)' AS check_name, CASE WHEN (true) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('nulls=', (SELECT count(*) FROM silver_orders WHERE order_delivered_customer_date IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'orders' AS table_name, 'delivered date not earlier than purchase date' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_orders WHERE order_delivered_customer_date < order_purchase_timestamp) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('violations=', (SELECT count(*) FROM silver_orders WHERE order_delivered_customer_date < order_purchase_timestamp)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'orders' AS table_name, 'carrier handover not earlier than purchase (flagged, not dropped)' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_orders WHERE order_delivered_carrier_date < order_purchase_timestamp) = 0) THEN 'PASS' ELSE 'FLAG' END AS result, CAST(concat('violations=', (SELECT count(*) FROM silver_orders WHERE order_delivered_carrier_date < order_purchase_timestamp)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'orders' AS table_name, 'status delivered has a delivery date (flagged, not dropped)' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_orders WHERE order_status = 'delivered' AND order_delivered_customer_date IS NULL) = 0) THEN 'PASS' ELSE 'FLAG' END AS result, CAST(concat('violations=', (SELECT count(*) FROM silver_orders WHERE order_status = 'delivered' AND order_delivered_customer_date IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'items' AS table_name, 'price and freight not negative' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_items WHERE price < 0 OR freight_value < 0) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('violations=', (SELECT count(*) FROM silver_items WHERE price < 0 OR freight_value < 0)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'reviews' AS table_name, 'review score between 1 and 5' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_reviews WHERE review_score NOT BETWEEN 1 AND 5) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('violations=', (SELECT count(*) FROM silver_reviews WHERE review_score NOT BETWEEN 1 AND 5)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'items' AS table_name, 'no orphan order_id (to orders.order_id)' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_items c LEFT ANTI JOIN silver_orders p ON c.order_id = p.order_id) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('orphans=', (SELECT count(*) FROM silver_items c LEFT ANTI JOIN silver_orders p ON c.order_id = p.order_id)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'items' AS table_name, 'no orphan product_id (to products.product_id)' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_items c LEFT ANTI JOIN silver_products p ON c.product_id = p.product_id) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('orphans=', (SELECT count(*) FROM silver_items c LEFT ANTI JOIN silver_products p ON c.product_id = p.product_id)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'items' AS table_name, 'no orphan seller_id (to sellers.seller_id)' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_items c LEFT ANTI JOIN silver_sellers p ON c.seller_id = p.seller_id) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('orphans=', (SELECT count(*) FROM silver_items c LEFT ANTI JOIN silver_sellers p ON c.seller_id = p.seller_id)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'orders' AS table_name, 'no orphan customer_id (to customers.customer_id)' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_orders c LEFT ANTI JOIN silver_customers p ON c.customer_id = p.customer_id) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('orphans=', (SELECT count(*) FROM silver_orders c LEFT ANTI JOIN silver_customers p ON c.customer_id = p.customer_id)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'reviews' AS table_name, 'no orphan order_id (to orders.order_id)' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_reviews c LEFT ANTI JOIN silver_orders p ON c.order_id = p.order_id) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('orphans=', (SELECT count(*) FROM silver_reviews c LEFT ANTI JOIN silver_orders p ON c.order_id = p.order_id)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'payments' AS table_name, 'no orphan order_id (to orders.order_id)' AS check_name, CASE WHEN ((SELECT count(*) FROM silver_payments c LEFT ANTI JOIN silver_orders p ON c.order_id = p.order_id) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('orphans=', (SELECT count(*) FROM silver_payments c LEFT ANTI JOIN silver_orders p ON c.order_id = p.order_id)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'customers' AS table_name, 'customers matched to a geo centroid (informational)' AS check_name, CASE WHEN (true) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('unmatched=', (SELECT count(*) FROM silver_customers WHERE lat IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'silver' AS layer, 'sellers' AS table_name, 'sellers matched to a geo centroid (informational)' AS check_name, CASE WHEN (true) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('unmatched=', (SELECT count(*) FROM silver_sellers WHERE lat IS NULL)) AS STRING) AS detail;

-- COMMAND ----------

SELECT result, count(*) AS checks FROM quality_log WHERE layer = 'silver' GROUP BY result;
