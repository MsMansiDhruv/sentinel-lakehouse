-- Databricks notebook source
-- MAGIC %md
-- MAGIC # REPLACE USING vs MERGE vs DELETE + INSERT
-- MAGIC **Created:** 2026-12-16 13:30 · **Compute:** Serverless Starter Warehouse (2X-Small) · **Schema:** `workspace.replace_bench_20261216`
-- MAGIC
-- MAGIC **The job:** 1,000 stores with 1,000 items each (1 million rows). Each round, 100 stores send a new full list with 900 items, so 100 items per store must disappear.
-- MAGIC
-- MAGIC **Questions:** Which way is fastest here? Do all four give the same table? What happens when a batch is sent twice?

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## How they differ
-- MAGIC | Way | What you write | Removed items | Late old data | Where it fits |
-- MAGIC |---|---|---|---|---|
-- MAGIC | `MERGE` | Match rules, including a scoped delete | Only if you add `WHEN NOT MATCHED BY SOURCE` | Your own version check | Row-level logic |
-- MAGIC | `DELETE` + `INSERT` | Two statements | Yes | Your own version check | Simple, but readers can see the gap between the two |
-- MAGIC | `INSERT ... REPLACE USING` | One statement | Yes | Your own version check | Atomic batch overwrite by key |
-- MAGIC | `REPLACE USING` flow | A rule, once | Yes | Handled by `SEQUENCE BY` | Continuous incremental pipelines |
-- MAGIC
-- MAGIC `REPLACE USING` flow is **declarative**: you state the rule and Databricks applies it on each refresh.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Setup
-- MAGIC Runs once. To run the notebook again, first run `DROP SCHEMA workspace.replace_bench_20261216 CASCADE;`

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.replace_bench_20261216;
CREATE TABLE workspace.replace_bench_20261216.base AS
SELECT CAST(s.id AS INT) AS store_id, CAST(i.id AS INT) AS item_id, CAST((s.id + i.id) % 100 AS INT) AS qty, 1 AS seq
FROM range(1000) s CROSS JOIN range(1000) i;

-- COMMAND ----------

CREATE TABLE workspace.replace_bench_20261216.t_merge AS SELECT * FROM workspace.replace_bench_20261216.base;
CREATE TABLE workspace.replace_bench_20261216.t_delins AS SELECT * FROM workspace.replace_bench_20261216.base;
CREATE TABLE workspace.replace_bench_20261216.t_insrep AS SELECT * FROM workspace.replace_bench_20261216.base;
CREATE TABLE workspace.replace_bench_20261216.src AS SELECT * FROM workspace.replace_bench_20261216.base;
CREATE TABLE workspace.replace_bench_20261216.timings (method STRING, round INT, seconds DOUBLE);

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE workspace.replace_bench_20261216.inv
FLOW REPLACE USING (store_id) SEQUENCE BY seq BY NAME
SELECT store_id, item_id, qty, seq FROM STREAM(workspace.replace_bench_20261216.src);

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE t0 TIMESTAMP;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Round 1

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_bench_20261216.batch AS
SELECT store_id, item_id, CAST((qty + 1) % 100 AS INT) AS qty, 2 AS seq
FROM workspace.replace_bench_20261216.base WHERE store_id % 10 = 1 AND item_id < 900;

-- COMMAND ----------

-- MERGE: the delete must be limited to the stores in this batch
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_bench_20261216.t_merge t USING workspace.replace_bench_20261216.batch s
ON t.store_id = s.store_id AND t.item_id = s.item_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.store_id % 10 = 1 THEN DELETE;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'MERGE', 1, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- DELETE + INSERT: two separate transactions
SET VAR t0 = current_timestamp();
DELETE FROM workspace.replace_bench_20261216.t_delins WHERE store_id IN (SELECT store_id FROM workspace.replace_bench_20261216.batch);
INSERT INTO workspace.replace_bench_20261216.t_delins SELECT * FROM workspace.replace_bench_20261216.batch;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'DELETE + INSERT', 1, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- INSERT ... REPLACE USING: one atomic statement
SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_bench_20261216.t_insrep REPLACE USING (store_id) SELECT * FROM workspace.replace_bench_20261216.batch;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'INSERT REPLACE USING', 1, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- REPLACE USING flow: append to the source, then refresh
SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_bench_20261216.src SELECT * FROM workspace.replace_bench_20261216.batch;
REFRESH STREAMING TABLE workspace.replace_bench_20261216.inv;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'REPLACE USING flow', 1, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Round 2

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_bench_20261216.batch AS
SELECT store_id, item_id, CAST((qty + 2) % 100 AS INT) AS qty, 3 AS seq
FROM workspace.replace_bench_20261216.base WHERE store_id % 10 = 2 AND item_id < 900;

-- COMMAND ----------

-- MERGE: the delete must be limited to the stores in this batch
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_bench_20261216.t_merge t USING workspace.replace_bench_20261216.batch s
ON t.store_id = s.store_id AND t.item_id = s.item_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.store_id % 10 = 2 THEN DELETE;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'MERGE', 2, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- DELETE + INSERT: two separate transactions
SET VAR t0 = current_timestamp();
DELETE FROM workspace.replace_bench_20261216.t_delins WHERE store_id IN (SELECT store_id FROM workspace.replace_bench_20261216.batch);
INSERT INTO workspace.replace_bench_20261216.t_delins SELECT * FROM workspace.replace_bench_20261216.batch;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'DELETE + INSERT', 2, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- INSERT ... REPLACE USING: one atomic statement
SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_bench_20261216.t_insrep REPLACE USING (store_id) SELECT * FROM workspace.replace_bench_20261216.batch;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'INSERT REPLACE USING', 2, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- REPLACE USING flow: append to the source, then refresh
SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_bench_20261216.src SELECT * FROM workspace.replace_bench_20261216.batch;
REFRESH STREAMING TABLE workspace.replace_bench_20261216.inv;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'REPLACE USING flow', 2, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Round 3

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_bench_20261216.batch AS
SELECT store_id, item_id, CAST((qty + 3) % 100 AS INT) AS qty, 4 AS seq
FROM workspace.replace_bench_20261216.base WHERE store_id % 10 = 3 AND item_id < 900;

-- COMMAND ----------

-- MERGE: the delete must be limited to the stores in this batch
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_bench_20261216.t_merge t USING workspace.replace_bench_20261216.batch s
ON t.store_id = s.store_id AND t.item_id = s.item_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.store_id % 10 = 3 THEN DELETE;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'MERGE', 3, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- DELETE + INSERT: two separate transactions
SET VAR t0 = current_timestamp();
DELETE FROM workspace.replace_bench_20261216.t_delins WHERE store_id IN (SELECT store_id FROM workspace.replace_bench_20261216.batch);
INSERT INTO workspace.replace_bench_20261216.t_delins SELECT * FROM workspace.replace_bench_20261216.batch;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'DELETE + INSERT', 3, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- INSERT ... REPLACE USING: one atomic statement
SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_bench_20261216.t_insrep REPLACE USING (store_id) SELECT * FROM workspace.replace_bench_20261216.batch;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'INSERT REPLACE USING', 3, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- REPLACE USING flow: append to the source, then refresh
SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_bench_20261216.src SELECT * FROM workspace.replace_bench_20261216.batch;
REFRESH STREAMING TABLE workspace.replace_bench_20261216.inv;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'REPLACE USING flow', 3, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Same answer?
-- MAGIC All four should show 970,000 rows and the same total.

-- COMMAND ----------

SELECT 'MERGE' AS method, count(*) AS row_count, sum(qty) AS total_qty FROM workspace.replace_bench_20261216.t_merge
UNION ALL
SELECT 'DELETE + INSERT' AS method, count(*) AS row_count, sum(qty) AS total_qty FROM workspace.replace_bench_20261216.t_delins
UNION ALL
SELECT 'INSERT REPLACE USING' AS method, count(*) AS row_count, sum(qty) AS total_qty FROM workspace.replace_bench_20261216.t_insrep
UNION ALL
SELECT 'REPLACE USING flow' AS method, count(*) AS row_count, sum(qty) AS total_qty FROM workspace.replace_bench_20261216.inv

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Timings (median of 3 rounds)
-- MAGIC Seconds include statement overhead. The flow also includes starting its refresh.

-- COMMAND ----------

SELECT method, round(median(seconds), 1) AS median_s, round(min(seconds), 1) AS min_s, round(max(seconds), 1) AS max_s
FROM workspace.replace_bench_20261216.timings WHERE round <= 3 GROUP BY method ORDER BY median_s

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Send round 3 twice
-- MAGIC Same rows, same version number. A safe load leaves the counts unchanged.

-- COMMAND ----------

-- MERGE: the delete must be limited to the stores in this batch
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_bench_20261216.t_merge t USING workspace.replace_bench_20261216.batch s
ON t.store_id = s.store_id AND t.item_id = s.item_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.store_id % 10 = 3 THEN DELETE;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'MERGE', 4, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- DELETE + INSERT: two separate transactions
SET VAR t0 = current_timestamp();
DELETE FROM workspace.replace_bench_20261216.t_delins WHERE store_id IN (SELECT store_id FROM workspace.replace_bench_20261216.batch);
INSERT INTO workspace.replace_bench_20261216.t_delins SELECT * FROM workspace.replace_bench_20261216.batch;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'DELETE + INSERT', 4, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- INSERT ... REPLACE USING: one atomic statement
SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_bench_20261216.t_insrep REPLACE USING (store_id) SELECT * FROM workspace.replace_bench_20261216.batch;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'INSERT REPLACE USING', 4, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- REPLACE USING flow: append to the source, then refresh
SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_bench_20261216.src SELECT * FROM workspace.replace_bench_20261216.batch;
REFRESH STREAMING TABLE workspace.replace_bench_20261216.inv;
INSERT INTO workspace.replace_bench_20261216.timings SELECT 'REPLACE USING flow', 4, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SELECT 'MERGE' AS method, count(*) AS row_count, sum(qty) AS total_qty FROM workspace.replace_bench_20261216.t_merge
UNION ALL
SELECT 'DELETE + INSERT' AS method, count(*) AS row_count, sum(qty) AS total_qty FROM workspace.replace_bench_20261216.t_delins
UNION ALL
SELECT 'INSERT REPLACE USING' AS method, count(*) AS row_count, sum(qty) AS total_qty FROM workspace.replace_bench_20261216.t_insrep
UNION ALL
SELECT 'REPLACE USING flow' AS method, count(*) AS row_count, sum(qty) AS total_qty FROM workspace.replace_bench_20261216.inv

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Limits of this test
-- MAGIC - One small warehouse, three rounds, fixed order. It shows behaviour, not a general speed ranking.
-- MAGIC - Late and missing-item behaviour of the flow was checked separately in `workspace.replace_lab`.
-- MAGIC
-- MAGIC ## Questions to practise
-- MAGIC 1. Why can readers see missing stores with `DELETE` + `INSERT`?
-- MAGIC 2. What would you change so a resent file cannot double rows in the flow?
-- MAGIC 3. At what batch size or frequency would you pick each way?
