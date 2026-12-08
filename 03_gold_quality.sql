-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 Gold: business tables, quality checks and KPI summary
-- MAGIC **Concept (medallion, Gold):** business-ready tables that answer the three dashboard questions.
-- MAGIC
-- MAGIC **Key engineering idea: aggregate before you join.** An order can have several items and several payment rows. Joining both straight onto the order would repeat rows and inflate revenue (join fan-out). So `silver_items` and `silver_payments` are first summed to one row per order (`GROUP BY order_id`) and then joined. Reconciliation checks prove the totals still match Silver.
-- MAGIC
-- MAGIC **Definitions**
-- MAGIC - **In scope:** `order_status = 'delivered'` and a customer delivery date exists (96,470 orders in the Checkpoint 4 run).
-- MAGIC - **delay_days** = delivered date minus estimated date, in days (negative = early).
-- MAGIC - **is_late** = 1 when `delay_days > 0`.
-- MAGIC
-- MAGIC | Gold table | Grain | Dashboard question |
-- MAGIC |---|---|---|
-- MAGIC | `gold_fact_orders` | one row per order | KPIs, monthly trend |
-- MAGIC | `gold_fact_order_items` | one row per item | category and seller detail |
-- MAGIC | `gold_order_seller` | one row per order and seller | feeds the next two tables |
-- MAGIC | `gold_seller_scorecard` | one row per seller | Q2: which sellers are late most often |
-- MAGIC | `gold_route_delay` | one row per seller-state to customer-state route | Q1: which routes have the lowest on-time rate |
-- MAGIC | `gold_review_gap` | late vs on time | Q3: what lateness costs in review score |
-- MAGIC | `gold_monthly_kpi` | one row per month | trend chart |
-- MAGIC | `gold_kpi_summary` | one row | counter tiles |

-- COMMAND ----------

USE CATALOG workspace;
CREATE SCHEMA IF NOT EXISTS olist;
USE SCHEMA olist;

-- COMMAND ----------

-- Business parameters used below: 30 orders minimum (sellers and routes), 15% late rate = high risk, 85% on-time floor for routes.
-- To change them, edit the numbers in gold_seller_scorecard and gold_route_delay.

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_fact_orders AS
WITH items_agg AS (            -- one row per order BEFORE joining (prevents join fan-out)
  SELECT order_id, max(order_item_id) AS n_items, count(DISTINCT seller_id) AS n_sellers,
         sum(price) AS items_value, sum(freight_value) AS freight_value, sum(price) + sum(freight_value) AS gmv
  FROM silver_items GROUP BY order_id
),
pay_agg AS (
  SELECT order_id, sum(payment_value) AS payment_value, max(payment_installments) AS max_installments
  FROM silver_payments GROUP BY order_id
),
base AS (
  SELECT o.*, c.customer_unique_id, c.customer_city, c.customer_state, c.lat AS cust_lat, c.lng AS cust_lng,
         a.n_items, a.n_sellers, a.items_value, a.freight_value, a.gmv,
         a.freight_value / NULLIF(a.gmv, 0) AS freight_share,
         p.payment_value, p.max_installments,
         r.review_score, r.has_comment, r.is_negative,
         date_format(o.order_purchase_timestamp, 'yyyy-MM') AS purchase_month,
         weekday(o.order_purchase_timestamp) AS purchase_dow, hour(o.order_purchase_timestamp) AS purchase_hour,
         (unix_timestamp(o.order_delivered_customer_date) - unix_timestamp(o.order_purchase_timestamp)) / 86400 AS delivery_days,
         (unix_timestamp(o.order_estimated_delivery_date) - unix_timestamp(o.order_purchase_timestamp)) / 86400 AS estimated_days,
         (unix_timestamp(o.order_delivered_customer_date) - unix_timestamp(o.order_estimated_delivery_date)) / 86400 AS delay_days,
         (o.order_status = 'delivered' AND o.order_delivered_customer_date IS NOT NULL) AS in_scope,
         (o.order_delivered_carrier_date < o.order_purchase_timestamp) AS flag_carrier_before_purchase
  FROM silver_orders o
  LEFT JOIN silver_customers c ON o.customer_id = c.customer_id
  LEFT JOIN items_agg a ON o.order_id = a.order_id
  LEFT JOIN pay_agg p ON o.order_id = p.order_id
  LEFT JOIN silver_reviews r ON o.order_id = r.order_id
)
SELECT *, CASE WHEN in_scope THEN CAST(delay_days > 0 AS INT) END AS is_late      -- NULL when not in scope
FROM base;

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_fact_order_items AS
SELECT i.order_id, i.order_item_id, i.product_id, i.seller_id, i.price, i.freight_value,
       p.category, p.product_weight_g, p.product_volume_cm3,
       s.seller_city, s.seller_state, s.lat AS seller_lat, s.lng AS seller_lng,
       f.customer_state, f.in_scope, f.is_late, f.delay_days, f.delivery_days, f.estimated_days, f.purchase_month, f.review_score,
       concat_ws(' -> ', s.seller_state, f.customer_state) AS route
FROM silver_items i
LEFT JOIN silver_products p ON i.product_id = p.product_id
LEFT JOIN silver_sellers s  ON i.seller_id = s.seller_id
LEFT JOIN gold_fact_orders f ON i.order_id = f.order_id;

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_dim_seller AS
SELECT seller_id, seller_city, seller_state, zip_prefix, lat, lng FROM silver_sellers;

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_dim_product AS
SELECT product_id, category, product_weight_g, product_volume_cm3, product_photos_qty FROM silver_products;

-- COMMAND ----------

-- Order x seller grain: each seller is judged once per order
CREATE OR REPLACE TABLE gold_order_seller AS
SELECT order_id, seller_id, count(order_item_id) AS items, sum(price) AS revenue,
       first(seller_state) AS seller_state, first(seller_city) AS seller_city, first(customer_state) AS customer_state,
       first(in_scope) AS in_scope, first(is_late) AS is_late, first(delay_days) AS delay_days,
       first(delivery_days) AS delivery_days, first(estimated_days) AS estimated_days, first(review_score) AS review_score,
       concat_ws(' -> ', first(seller_state), first(customer_state)) AS route
FROM gold_fact_order_items
GROUP BY order_id, seller_id;

-- COMMAND ----------

-- Q2: seller scorecard
CREATE OR REPLACE TABLE gold_seller_scorecard AS
WITH agg AS (
  SELECT seller_id, count(DISTINCT order_id) AS orders, sum(items) AS items_sold, sum(revenue) AS revenue,
         sum(is_late) AS late_orders, avg(is_late) AS late_rate, avg(delay_days) AS avg_delay_days,
         avg(CASE WHEN delay_days > 0 THEN delay_days END) AS avg_days_late_when_late,
         avg(delivery_days) AS avg_delivery_days, avg(review_score) AS avg_review
  FROM gold_order_seller WHERE in_scope GROUP BY seller_id
),
flagged AS (
  SELECT a.*, d.seller_city, d.seller_state, 1 - a.late_rate AS on_time_rate,
         a.orders >= 30 AS scored,
         (a.orders >= 30 AND a.late_rate >= 0.15) AS high_risk
  FROM agg a LEFT JOIN gold_dim_seller d ON a.seller_id = d.seller_id
)
SELECT *, CASE WHEN high_risk THEN row_number() OVER (PARTITION BY high_risk ORDER BY late_orders DESC, seller_id) END AS contact_priority
FROM flagged;

-- COMMAND ----------

-- Q1: route delay table (seller state -> customer state)
CREATE OR REPLACE TABLE gold_route_delay AS
WITH agg AS (
  SELECT seller_state, customer_state, route, count(DISTINCT order_id) AS orders, 1 - avg(is_late) AS on_time_rate,
         avg(delay_days) AS avg_delay_days, avg(estimated_days) AS avg_estimated_days,
         avg(delivery_days) AS avg_delivery_days, avg(review_score) AS avg_review
  FROM gold_order_seller WHERE in_scope GROUP BY seller_state, customer_state, route
)
SELECT *, orders >= 30 AS scored,
       (orders >= 30 AND on_time_rate < 0.85) AS promise_unrealistic
FROM agg;

-- COMMAND ----------

-- Q3: review gap, late vs on time
CREATE OR REPLACE TABLE gold_review_gap AS
SELECT CASE WHEN is_late = 1 THEN 'Late' ELSE 'On time' END AS delivery,
       count(*) AS orders, avg(review_score) AS avg_review, avg(CAST(is_negative AS DOUBLE)) AS pct_negative
FROM gold_fact_orders WHERE in_scope AND review_score IS NOT NULL
GROUP BY CASE WHEN is_late = 1 THEN 'Late' ELSE 'On time' END;

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_monthly_kpi AS
SELECT purchase_month, count(*) AS orders, sum(gmv) AS gmv, 1 - avg(is_late) AS on_time_rate,
       avg(delay_days) AS avg_delay_days, avg(review_score) AS avg_review
FROM gold_fact_orders WHERE in_scope GROUP BY purchase_month;

-- COMMAND ----------

-- One-row summary for the dashboard counter tiles
CREATE OR REPLACE TABLE gold_kpi_summary AS
SELECT
  (SELECT count(*) FROM silver_orders)                                   AS orders_total,
  (SELECT count(*) FROM gold_fact_orders WHERE in_scope)                 AS orders_in_scope,
  (SELECT 1 - avg(is_late) FROM gold_fact_orders WHERE in_scope)         AS on_time_rate,
  (SELECT avg(is_late) FROM gold_fact_orders WHERE in_scope)             AS late_rate,
  (SELECT sum(is_late) FROM gold_fact_orders WHERE in_scope)             AS late_orders,
  (SELECT avg(delay_days) FROM gold_fact_orders WHERE in_scope)          AS avg_delay_days,
  (SELECT count(*) FROM gold_seller_scorecard WHERE scored)              AS sellers_scored,
  (SELECT count(*) FROM gold_seller_scorecard WHERE high_risk)           AS high_risk_sellers,
  (SELECT sum(late_orders) FROM gold_seller_scorecard WHERE high_risk)   AS high_risk_late_orders,
  (SELECT sum(late_orders) FROM gold_seller_scorecard WHERE high_risk)
     / (SELECT sum(is_late) FROM gold_fact_orders WHERE in_scope)        AS high_risk_share_of_late,
  (SELECT count(*) FROM gold_route_delay WHERE scored)                   AS routes_scored,
  (SELECT count(*) FROM gold_route_delay WHERE promise_unrealistic)      AS routes_flagged,
  (SELECT avg_review FROM gold_review_gap WHERE delivery = 'On time')    AS review_on_time,
  (SELECT avg_review FROM gold_review_gap WHERE delivery = 'Late')       AS review_late,
  (SELECT avg_review FROM gold_review_gap WHERE delivery = 'On time')
     - (SELECT avg_review FROM gold_review_gap WHERE delivery = 'Late')  AS review_gap;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Quality checks (Silver to Gold)
-- MAGIC Grain, uniqueness and reconciliation: Gold totals must equal Silver totals, which proves no join inflated the numbers.

-- COMMAND ----------

INSERT INTO quality_log
SELECT current_timestamp() AS run_ts, 'gold' AS layer, 'fact_orders' AS table_name, 'one row per order (rows equal Silver orders)' AS check_name, CASE WHEN ((SELECT count(*) FROM gold_fact_orders) = (SELECT count(*) FROM silver_orders)) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat((SELECT count(*) FROM gold_fact_orders), ' vs ', (SELECT count(*) FROM silver_orders)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'gold' AS layer, 'fact_orders' AS table_name, 'order_id unique' AS check_name, CASE WHEN ((SELECT count(*) - count(DISTINCT order_id) FROM gold_fact_orders) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('duplicates=', (SELECT count(*) - count(DISTINCT order_id) FROM gold_fact_orders)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'gold' AS layer, 'fact_order_items' AS table_name, 'every item row kept (rows equal Silver items)' AS check_name, CASE WHEN ((SELECT count(*) FROM gold_fact_order_items) = (SELECT count(*) FROM silver_items)) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat((SELECT count(*) FROM gold_fact_order_items), ' vs ', (SELECT count(*) FROM silver_items)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'gold' AS layer, 'fact_order_items' AS table_name, 'item price total reconciles to Silver' AS check_name, CASE WHEN (abs((SELECT sum(price) FROM gold_fact_order_items) - (SELECT sum(price) FROM silver_items)) < 0.01) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat((SELECT sum(price) FROM gold_fact_order_items), ' vs ', (SELECT sum(price) FROM silver_items)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'gold' AS layer, 'fact_order_items' AS table_name, 'freight total reconciles to Silver' AS check_name, CASE WHEN (abs((SELECT sum(freight_value) FROM gold_fact_order_items) - (SELECT sum(freight_value) FROM silver_items)) < 0.01) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat((SELECT sum(freight_value) FROM gold_fact_order_items), ' vs ', (SELECT sum(freight_value) FROM silver_items)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'gold' AS layer, 'fact_orders' AS table_name, 'payment total reconciles to Silver' AS check_name, CASE WHEN (abs((SELECT sum(payment_value) FROM gold_fact_orders) - (SELECT sum(payment_value) FROM silver_payments)) < 0.01) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat((SELECT sum(payment_value) FROM gold_fact_orders), ' vs ', (SELECT sum(payment_value) FROM silver_payments)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'gold' AS layer, 'fact_orders' AS table_name, 'no order without a customer key' AS check_name, CASE WHEN ((SELECT count(*) FROM gold_fact_orders WHERE customer_unique_id IS NULL) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('violations=', (SELECT count(*) FROM gold_fact_orders WHERE customer_unique_id IS NULL)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'gold' AS layer, 'seller_scorecard' AS table_name, 'one row per seller' AS check_name, CASE WHEN ((SELECT count(*) - count(DISTINCT seller_id) FROM gold_seller_scorecard) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('duplicates=', (SELECT count(*) - count(DISTINCT seller_id) FROM gold_seller_scorecard)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'gold' AS layer, 'route_delay' AS table_name, 'one row per route' AS check_name, CASE WHEN ((SELECT count(*) - count(DISTINCT route) FROM gold_route_delay) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('duplicates=', (SELECT count(*) - count(DISTINCT route) FROM gold_route_delay)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'gold' AS layer, 'seller_scorecard' AS table_name, 'late rate between 0 and 1' AS check_name, CASE WHEN ((SELECT count(*) FROM gold_seller_scorecard WHERE late_rate NOT BETWEEN 0 AND 1) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('violations=', (SELECT count(*) FROM gold_seller_scorecard WHERE late_rate NOT BETWEEN 0 AND 1)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'gold' AS layer, 'route_delay' AS table_name, 'on-time rate between 0 and 1' AS check_name, CASE WHEN ((SELECT count(*) FROM gold_route_delay WHERE on_time_rate NOT BETWEEN 0 AND 1) = 0) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('violations=', (SELECT count(*) FROM gold_route_delay WHERE on_time_rate NOT BETWEEN 0 AND 1)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'gold' AS layer, 'fact_orders' AS table_name, 'on-time and late orders add up to in-scope orders' AS check_name, CASE WHEN ((SELECT count(is_late) FROM gold_fact_orders) = (SELECT count(*) FROM gold_fact_orders WHERE in_scope)) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat((SELECT count(is_late) FROM gold_fact_orders), ' vs ', (SELECT count(*) FROM gold_fact_orders WHERE in_scope)) AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'gold' AS layer, 'order_seller' AS table_name, 'order-seller rows (informational)' AS check_name, CASE WHEN (true) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('rows=', (SELECT count(*) FROM gold_order_seller), '; multi-seller orders=', (SELECT count(*) FROM gold_fact_orders WHERE n_sellers > 1)) AS STRING) AS detail;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Final quality summary

-- COMMAND ----------

SELECT layer, result, count(*) AS checks FROM quality_log GROUP BY layer, result ORDER BY layer, result;

-- COMMAND ----------

SELECT layer, table_name, check_name, result, detail FROM quality_log WHERE result <> 'PASS';
