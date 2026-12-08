-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 01 Bronze: load the raw files unchanged
-- MAGIC **Concept (medallion, Bronze):** keep the raw truth. Every column stays **text** (`inferColumnTypes => false`), so zip prefixes keep leading zeros and nothing is altered.
-- MAGIC Two audit columns are added: `_source_file` (from the file metadata) and `_load_ts`.
-- MAGIC
-- MAGIC **Engine:** Databricks SQL on serverless compute, with `read_files()` reading the CSVs from the Unity Catalog Volume and `CREATE TABLE` writing Delta tables.
-- MAGIC
-- MAGIC **Output tables:** `bronze_orders`, `bronze_items`, `bronze_payments`, `bronze_reviews`, `bronze_customers`, `bronze_sellers`, `bronze_geo`, `bronze_products`, `bronze_cat_tr`
-- MAGIC
-- MAGIC **Dashboard link:** nothing is shown directly. Bronze proves every dashboard number traces back to the source files.

-- COMMAND ----------

USE CATALOG workspace;
CREATE SCHEMA IF NOT EXISTS olist;
USE SCHEMA olist;

-- COMMAND ----------

-- Fresh quality log for this pipeline run
CREATE OR REPLACE TABLE quality_log (
  run_ts TIMESTAMP, layer STRING, table_name STRING, check_name STRING, result STRING, detail STRING
);

-- COMMAND ----------

CREATE OR REPLACE TABLE bronze_orders AS
SELECT *, _metadata.file_name AS _source_file, current_timestamp() AS _load_ts
FROM read_files('/Volumes/project/default/project/olist_orders_dataset.csv',
  format => 'csv', header => true, inferColumnTypes => false,
  multiLine => true, quote => '"', escape => '"');

-- COMMAND ----------

CREATE OR REPLACE TABLE bronze_items AS
SELECT *, _metadata.file_name AS _source_file, current_timestamp() AS _load_ts
FROM read_files('/Volumes/project/default/project/olist_order_items_dataset.csv',
  format => 'csv', header => true, inferColumnTypes => false,
  multiLine => true, quote => '"', escape => '"');

-- COMMAND ----------

CREATE OR REPLACE TABLE bronze_payments AS
SELECT *, _metadata.file_name AS _source_file, current_timestamp() AS _load_ts
FROM read_files('/Volumes/project/default/project/olist_order_payments_dataset.csv',
  format => 'csv', header => true, inferColumnTypes => false,
  multiLine => true, quote => '"', escape => '"');

-- COMMAND ----------

CREATE OR REPLACE TABLE bronze_reviews AS
SELECT *, _metadata.file_name AS _source_file, current_timestamp() AS _load_ts
FROM read_files('/Volumes/project/default/project/olist_order_reviews_dataset.csv',
  format => 'csv', header => true, inferColumnTypes => false,
  multiLine => true, quote => '"', escape => '"');

-- COMMAND ----------

CREATE OR REPLACE TABLE bronze_customers AS
SELECT *, _metadata.file_name AS _source_file, current_timestamp() AS _load_ts
FROM read_files('/Volumes/project/default/project/olist_customers_dataset.csv',
  format => 'csv', header => true, inferColumnTypes => false,
  multiLine => true, quote => '"', escape => '"');

-- COMMAND ----------

CREATE OR REPLACE TABLE bronze_sellers AS
SELECT *, _metadata.file_name AS _source_file, current_timestamp() AS _load_ts
FROM read_files('/Volumes/project/default/project/olist_sellers_dataset.csv',
  format => 'csv', header => true, inferColumnTypes => false,
  multiLine => true, quote => '"', escape => '"');

-- COMMAND ----------

CREATE OR REPLACE TABLE bronze_geo AS
SELECT *, _metadata.file_name AS _source_file, current_timestamp() AS _load_ts
FROM read_files('/Volumes/project/default/project/olist_geolocation_dataset.csv',
  format => 'csv', header => true, inferColumnTypes => false,
  multiLine => true, quote => '"', escape => '"');

-- COMMAND ----------

CREATE OR REPLACE TABLE bronze_products AS
SELECT *, _metadata.file_name AS _source_file, current_timestamp() AS _load_ts
FROM read_files('/Volumes/project/default/project/olist_products_dataset.csv',
  format => 'csv', header => true, inferColumnTypes => false,
  multiLine => true, quote => '"', escape => '"');

-- COMMAND ----------

CREATE OR REPLACE TABLE bronze_cat_tr AS
SELECT *, _metadata.file_name AS _source_file, current_timestamp() AS _load_ts
FROM read_files('/Volumes/project/default/project/product_category_name_translation.csv',
  format => 'csv', header => true, inferColumnTypes => false,
  multiLine => true, quote => '"', escape => '"');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Bronze quality check
-- MAGIC Row counts must equal the documented record counts of the Olist dataset.

-- COMMAND ----------

INSERT INTO quality_log
SELECT current_timestamp() AS run_ts, 'bronze' AS layer, 'orders' AS table_name, 'rows loaded equal documented source records' AS check_name, CASE WHEN ((SELECT count(*) FROM bronze_orders) = 99441) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('bronze=', (SELECT count(*) FROM bronze_orders), ' expected=99441') AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'bronze' AS layer, 'items' AS table_name, 'rows loaded equal documented source records' AS check_name, CASE WHEN ((SELECT count(*) FROM bronze_items) = 112650) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('bronze=', (SELECT count(*) FROM bronze_items), ' expected=112650') AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'bronze' AS layer, 'payments' AS table_name, 'rows loaded equal documented source records' AS check_name, CASE WHEN ((SELECT count(*) FROM bronze_payments) = 103886) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('bronze=', (SELECT count(*) FROM bronze_payments), ' expected=103886') AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'bronze' AS layer, 'reviews' AS table_name, 'rows loaded equal documented source records' AS check_name, CASE WHEN ((SELECT count(*) FROM bronze_reviews) = 99224) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('bronze=', (SELECT count(*) FROM bronze_reviews), ' expected=99224') AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'bronze' AS layer, 'customers' AS table_name, 'rows loaded equal documented source records' AS check_name, CASE WHEN ((SELECT count(*) FROM bronze_customers) = 99441) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('bronze=', (SELECT count(*) FROM bronze_customers), ' expected=99441') AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'bronze' AS layer, 'sellers' AS table_name, 'rows loaded equal documented source records' AS check_name, CASE WHEN ((SELECT count(*) FROM bronze_sellers) = 3095) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('bronze=', (SELECT count(*) FROM bronze_sellers), ' expected=3095') AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'bronze' AS layer, 'geo' AS table_name, 'rows loaded equal documented source records' AS check_name, CASE WHEN ((SELECT count(*) FROM bronze_geo) = 1000163) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('bronze=', (SELECT count(*) FROM bronze_geo), ' expected=1000163') AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'bronze' AS layer, 'products' AS table_name, 'rows loaded equal documented source records' AS check_name, CASE WHEN ((SELECT count(*) FROM bronze_products) = 32951) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('bronze=', (SELECT count(*) FROM bronze_products), ' expected=32951') AS STRING) AS detail
UNION ALL
SELECT current_timestamp() AS run_ts, 'bronze' AS layer, 'cat_tr' AS table_name, 'rows loaded equal documented source records' AS check_name, CASE WHEN ((SELECT count(*) FROM bronze_cat_tr) = 71) THEN 'PASS' ELSE 'FAIL' END AS result, CAST(concat('bronze=', (SELECT count(*) FROM bronze_cat_tr), ' expected=71') AS STRING) AS detail;

-- COMMAND ----------

SELECT table_name, result, detail FROM quality_log WHERE layer = 'bronze';
