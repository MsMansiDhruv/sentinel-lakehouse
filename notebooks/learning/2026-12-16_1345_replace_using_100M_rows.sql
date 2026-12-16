-- Databricks notebook source
-- MAGIC %md
-- MAGIC # REPLACE USING at 100 million rows
-- MAGIC **Created:** 2026-12-16 13:45 · **Compute:** Serverless Starter Warehouse (2X-Small) · **Schema:** `workspace.replace_bench_100m`
-- MAGIC
-- MAGIC 100,000 stores with 1,000 items each. Each round, 10,000 stores send a new full list of 900 items (9 million rows), so 100 items per store must disappear.
-- MAGIC
-- MAGIC | Your batch holds | Use | Why |
-- MAGIC |---|---|---|
-- MAGIC | The **full** list for each store | `REPLACE USING` | Dropped items are removed without a delete rule |
-- MAGIC | **Only changed** rows | `MERGE` | Replace would delete everything you did not send |
-- MAGIC
-- MAGIC **Plain upsert** (`MERGE` with update and insert only) is included to show the difference.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Setup
-- MAGIC Runs once. To run the notebook again, first run `DROP SCHEMA workspace.replace_bench_100m CASCADE;`

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.replace_bench_100m;
CREATE TABLE workspace.replace_bench_100m.base AS
SELECT CAST(id DIV 1000 AS INT) AS store_id, CAST(id % 1000 AS INT) AS item_id, CAST(id % 100 AS INT) AS qty, 1 AS seq
FROM range(100000000);

-- COMMAND ----------

-- Shallow clones: each method starts from the same files
CREATE TABLE workspace.replace_bench_100m.t_merge SHALLOW CLONE workspace.replace_bench_100m.base;
CREATE TABLE workspace.replace_bench_100m.t_upsert SHALLOW CLONE workspace.replace_bench_100m.base;
CREATE TABLE workspace.replace_bench_100m.t_delins SHALLOW CLONE workspace.replace_bench_100m.base;
CREATE TABLE workspace.replace_bench_100m.t_insrep SHALLOW CLONE workspace.replace_bench_100m.base;
CREATE TABLE workspace.replace_bench_100m.src AS SELECT * FROM workspace.replace_bench_100m.base;
CREATE TABLE workspace.replace_bench_100m.timings (method STRING, round INT, seconds DOUBLE);

-- COMMAND ----------

-- Read once so the first method is not the only one reading cold files
SELECT count(*) AS row_count, sum(qty) AS total_qty FROM workspace.replace_bench_100m.base;

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE t0 TIMESTAMP;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
CREATE OR REFRESH STREAMING TABLE workspace.replace_bench_100m.inv
FLOW REPLACE USING (store_id) SEQUENCE BY seq BY NAME
SELECT store_id, item_id, qty, seq FROM STREAM(workspace.replace_bench_100m.src);
INSERT INTO workspace.replace_bench_100m.timings SELECT 'flow: first load of 100M', 0, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Round 1

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_bench_100m.batch AS
SELECT store_id, item_id, CAST((qty + 1) % 100 AS INT) AS qty, 2 AS seq
FROM workspace.replace_bench_100m.base WHERE store_id % 10 = 1 AND item_id < 900;

-- COMMAND ----------

-- MERGE written to behave like a replace
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_bench_100m.t_merge t USING workspace.replace_bench_100m.batch s
ON t.store_id = s.store_id AND t.item_id = s.item_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.store_id % 10 = 1 THEN DELETE;
INSERT INTO workspace.replace_bench_100m.timings SELECT 'MERGE with delete', 1, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- Plain upsert: no delete rule
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_bench_100m.t_upsert t USING workspace.replace_bench_100m.batch s
ON t.store_id = s.store_id AND t.item_id = s.item_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
INSERT INTO workspace.replace_bench_100m.timings SELECT 'plain upsert', 1, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
DELETE FROM workspace.replace_bench_100m.t_delins WHERE store_id IN (SELECT store_id FROM workspace.replace_bench_100m.batch);
INSERT INTO workspace.replace_bench_100m.t_delins SELECT * FROM workspace.replace_bench_100m.batch;
INSERT INTO workspace.replace_bench_100m.timings SELECT 'DELETE + INSERT', 1, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_bench_100m.t_insrep REPLACE USING (store_id) SELECT * FROM workspace.replace_bench_100m.batch;
INSERT INTO workspace.replace_bench_100m.timings SELECT 'INSERT REPLACE USING', 1, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_bench_100m.src SELECT * FROM workspace.replace_bench_100m.batch;
REFRESH STREAMING TABLE workspace.replace_bench_100m.inv;
INSERT INTO workspace.replace_bench_100m.timings SELECT 'REPLACE USING flow', 1, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Round 2

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_bench_100m.batch AS
SELECT store_id, item_id, CAST((qty + 2) % 100 AS INT) AS qty, 3 AS seq
FROM workspace.replace_bench_100m.base WHERE store_id % 10 = 2 AND item_id < 900;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
DELETE FROM workspace.replace_bench_100m.t_delins WHERE store_id IN (SELECT store_id FROM workspace.replace_bench_100m.batch);
INSERT INTO workspace.replace_bench_100m.t_delins SELECT * FROM workspace.replace_bench_100m.batch;
INSERT INTO workspace.replace_bench_100m.timings SELECT 'DELETE + INSERT', 2, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_bench_100m.t_insrep REPLACE USING (store_id) SELECT * FROM workspace.replace_bench_100m.batch;
INSERT INTO workspace.replace_bench_100m.timings SELECT 'INSERT REPLACE USING', 2, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MERGE written to behave like a replace
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_bench_100m.t_merge t USING workspace.replace_bench_100m.batch s
ON t.store_id = s.store_id AND t.item_id = s.item_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.store_id % 10 = 2 THEN DELETE;
INSERT INTO workspace.replace_bench_100m.timings SELECT 'MERGE with delete', 2, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- Plain upsert: no delete rule
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_bench_100m.t_upsert t USING workspace.replace_bench_100m.batch s
ON t.store_id = s.store_id AND t.item_id = s.item_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
INSERT INTO workspace.replace_bench_100m.timings SELECT 'plain upsert', 2, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_bench_100m.src SELECT * FROM workspace.replace_bench_100m.batch;
REFRESH STREAMING TABLE workspace.replace_bench_100m.inv;
INSERT INTO workspace.replace_bench_100m.timings SELECT 'REPLACE USING flow', 2, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Round 3

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_bench_100m.batch AS
SELECT store_id, item_id, CAST((qty + 3) % 100 AS INT) AS qty, 4 AS seq
FROM workspace.replace_bench_100m.base WHERE store_id % 10 = 3 AND item_id < 900;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_bench_100m.t_insrep REPLACE USING (store_id) SELECT * FROM workspace.replace_bench_100m.batch;
INSERT INTO workspace.replace_bench_100m.timings SELECT 'INSERT REPLACE USING', 3, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MERGE written to behave like a replace
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_bench_100m.t_merge t USING workspace.replace_bench_100m.batch s
ON t.store_id = s.store_id AND t.item_id = s.item_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.store_id % 10 = 3 THEN DELETE;
INSERT INTO workspace.replace_bench_100m.timings SELECT 'MERGE with delete', 3, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- Plain upsert: no delete rule
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_bench_100m.t_upsert t USING workspace.replace_bench_100m.batch s
ON t.store_id = s.store_id AND t.item_id = s.item_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
INSERT INTO workspace.replace_bench_100m.timings SELECT 'plain upsert', 3, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
DELETE FROM workspace.replace_bench_100m.t_delins WHERE store_id IN (SELECT store_id FROM workspace.replace_bench_100m.batch);
INSERT INTO workspace.replace_bench_100m.t_delins SELECT * FROM workspace.replace_bench_100m.batch;
INSERT INTO workspace.replace_bench_100m.timings SELECT 'DELETE + INSERT', 3, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_bench_100m.src SELECT * FROM workspace.replace_bench_100m.batch;
REFRESH STREAMING TABLE workspace.replace_bench_100m.inv;
INSERT INTO workspace.replace_bench_100m.timings SELECT 'REPLACE USING flow', 3, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Same answer?
-- MAGIC Expected: 97,000,000 rows. Plain upsert keeps the dropped items, so it stays at 100,000,000.

-- COMMAND ----------

SELECT 'MERGE with delete' AS method, count(*) AS row_count, sum(qty) AS total_qty FROM workspace.replace_bench_100m.t_merge
UNION ALL
SELECT 'plain upsert' AS method, count(*) AS row_count, sum(qty) AS total_qty FROM workspace.replace_bench_100m.t_upsert
UNION ALL
SELECT 'DELETE + INSERT' AS method, count(*) AS row_count, sum(qty) AS total_qty FROM workspace.replace_bench_100m.t_delins
UNION ALL
SELECT 'INSERT REPLACE USING' AS method, count(*) AS row_count, sum(qty) AS total_qty FROM workspace.replace_bench_100m.t_insrep
UNION ALL
SELECT 'REPLACE USING flow' AS method, count(*) AS row_count, sum(qty) AS total_qty FROM workspace.replace_bench_100m.inv

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Timings (median of 3 rounds)
-- MAGIC The flow time includes appending to its source and starting the refresh.

-- COMMAND ----------

SELECT method, round(median(seconds), 1) AS median_s, round(min(seconds), 1) AS min_s, round(max(seconds), 1) AS max_s
FROM workspace.replace_bench_100m.timings GROUP BY method ORDER BY median_s

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Add this lesson to the register

-- COMMAND ----------

INSERT INTO workspace.learning.lessons REPLACE USING (notebook)
SELECT DATE'2026-12-16' AS lesson_date, '2026-12-16_1345_replace_using_100M_rows' AS notebook, 'REPLACE USING' AS feature, 'done' AS status,
  '100M rows, median seconds: ' || concat_ws(', ', sort_array(collect_list(method || ' ' || s))) AS finding
FROM (SELECT method, CAST(round(median(seconds), 1) AS STRING) AS s FROM workspace.replace_bench_100m.timings WHERE round > 0 GROUP BY method);
