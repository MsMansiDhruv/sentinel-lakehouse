-- Databricks notebook source
-- MAGIC %md
-- MAGIC # REPLACE USING on a public sample: TPC-H order lines
-- MAGIC **Created:** 2026-12-16 14:38 · **Data:** `samples.tpch.lineitem` · **Compute:** Serverless Starter Warehouse (2X-Small) · **Schema:** `workspace.replace_tpch`
-- MAGIC
-- MAGIC **The job:** an order is resent with its **full** list of lines. In each round 1 in 10 orders is resent, with lines 3 and 6 removed and the quantity changed. Line 1 is always kept, because a key with no rows in the batch cannot be replaced.
-- MAGIC
-- MAGIC This uses TPC-H sample data. It is not a TPC benchmark and is not comparable with published TPC results.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Check the data
-- MAGIC The pair (`l_orderkey`, `l_linenumber`) must be unique.

-- COMMAND ----------

SELECT count(*) AS row_count, count(DISTINCT l_orderkey) AS orders, count(DISTINCT l_orderkey, l_linenumber) AS unique_lines FROM samples.tpch.lineitem;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Setup
-- MAGIC Runs once. To run again, first run `DROP SCHEMA workspace.replace_tpch CASCADE;`

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.replace_tpch;
CREATE TABLE workspace.replace_tpch.base AS SELECT *, 1 AS seq FROM samples.tpch.lineitem;

-- COMMAND ----------

CREATE TABLE workspace.replace_tpch.t_merge SHALLOW CLONE workspace.replace_tpch.base;
CREATE TABLE workspace.replace_tpch.t_upsert SHALLOW CLONE workspace.replace_tpch.base;
CREATE TABLE workspace.replace_tpch.t_delins SHALLOW CLONE workspace.replace_tpch.base;
CREATE TABLE workspace.replace_tpch.t_insrep SHALLOW CLONE workspace.replace_tpch.base;
CREATE TABLE workspace.replace_tpch.src AS SELECT * FROM workspace.replace_tpch.base;
CREATE TABLE workspace.replace_tpch.timings (method STRING, round INT, seconds DOUBLE);

-- COMMAND ----------

SELECT count(*) AS row_count, sum(l_quantity) AS total_qty FROM workspace.replace_tpch.base;

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE t0 TIMESTAMP;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
CREATE OR REFRESH STREAMING TABLE workspace.replace_tpch.inv
FLOW REPLACE USING (l_orderkey) SEQUENCE BY seq BY NAME
SELECT * FROM STREAM(workspace.replace_tpch.src);
INSERT INTO workspace.replace_tpch.timings SELECT 'flow: first load', 0, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Round 1

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_tpch.batch AS
SELECT
  l_orderkey,
  l_partkey,
  l_suppkey,
  l_linenumber,
  CAST(l_quantity + 1 AS DECIMAL(18,2)) AS l_quantity,
  l_extendedprice,
  l_discount,
  l_tax,
  l_returnflag,
  l_linestatus,
  l_shipdate,
  l_commitdate,
  l_receiptdate,
  l_shipinstruct,
  l_shipmode,
  l_comment,
  2 AS seq
FROM workspace.replace_tpch.base WHERE l_orderkey % 10 = 1 AND l_linenumber NOT IN (3, 6);
SELECT count(*) AS batch_rows, count(DISTINCT l_orderkey) AS batch_orders FROM workspace.replace_tpch.batch;

-- COMMAND ----------

-- MERGE with a delete rule limited to the orders in this batch
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_tpch.t_merge t USING workspace.replace_tpch.batch s
ON t.l_orderkey = s.l_orderkey AND t.l_linenumber = s.l_linenumber
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.l_orderkey % 10 = 1 THEN DELETE;
INSERT INTO workspace.replace_tpch.timings SELECT 'MERGE with delete', 1, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- Plain upsert: no delete rule
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_tpch.t_upsert t USING workspace.replace_tpch.batch s
ON t.l_orderkey = s.l_orderkey AND t.l_linenumber = s.l_linenumber
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
INSERT INTO workspace.replace_tpch.timings SELECT 'plain upsert', 1, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
DELETE FROM workspace.replace_tpch.t_delins WHERE l_orderkey IN (SELECT l_orderkey FROM workspace.replace_tpch.batch);
INSERT INTO workspace.replace_tpch.t_delins SELECT * FROM workspace.replace_tpch.batch;
INSERT INTO workspace.replace_tpch.timings SELECT 'DELETE + INSERT', 1, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_tpch.t_insrep REPLACE USING (l_orderkey) SELECT * FROM workspace.replace_tpch.batch;
INSERT INTO workspace.replace_tpch.timings SELECT 'INSERT REPLACE USING', 1, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_tpch.src SELECT * FROM workspace.replace_tpch.batch;
REFRESH STREAMING TABLE workspace.replace_tpch.inv;
INSERT INTO workspace.replace_tpch.timings SELECT 'REPLACE USING flow', 1, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Round 2

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_tpch.batch AS
SELECT
  l_orderkey,
  l_partkey,
  l_suppkey,
  l_linenumber,
  CAST(l_quantity + 2 AS DECIMAL(18,2)) AS l_quantity,
  l_extendedprice,
  l_discount,
  l_tax,
  l_returnflag,
  l_linestatus,
  l_shipdate,
  l_commitdate,
  l_receiptdate,
  l_shipinstruct,
  l_shipmode,
  l_comment,
  3 AS seq
FROM workspace.replace_tpch.base WHERE l_orderkey % 10 = 2 AND l_linenumber NOT IN (3, 6);
SELECT count(*) AS batch_rows, count(DISTINCT l_orderkey) AS batch_orders FROM workspace.replace_tpch.batch;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
DELETE FROM workspace.replace_tpch.t_delins WHERE l_orderkey IN (SELECT l_orderkey FROM workspace.replace_tpch.batch);
INSERT INTO workspace.replace_tpch.t_delins SELECT * FROM workspace.replace_tpch.batch;
INSERT INTO workspace.replace_tpch.timings SELECT 'DELETE + INSERT', 2, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_tpch.t_insrep REPLACE USING (l_orderkey) SELECT * FROM workspace.replace_tpch.batch;
INSERT INTO workspace.replace_tpch.timings SELECT 'INSERT REPLACE USING', 2, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MERGE with a delete rule limited to the orders in this batch
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_tpch.t_merge t USING workspace.replace_tpch.batch s
ON t.l_orderkey = s.l_orderkey AND t.l_linenumber = s.l_linenumber
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.l_orderkey % 10 = 2 THEN DELETE;
INSERT INTO workspace.replace_tpch.timings SELECT 'MERGE with delete', 2, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- Plain upsert: no delete rule
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_tpch.t_upsert t USING workspace.replace_tpch.batch s
ON t.l_orderkey = s.l_orderkey AND t.l_linenumber = s.l_linenumber
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
INSERT INTO workspace.replace_tpch.timings SELECT 'plain upsert', 2, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_tpch.src SELECT * FROM workspace.replace_tpch.batch;
REFRESH STREAMING TABLE workspace.replace_tpch.inv;
INSERT INTO workspace.replace_tpch.timings SELECT 'REPLACE USING flow', 2, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Round 3

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_tpch.batch AS
SELECT
  l_orderkey,
  l_partkey,
  l_suppkey,
  l_linenumber,
  CAST(l_quantity + 3 AS DECIMAL(18,2)) AS l_quantity,
  l_extendedprice,
  l_discount,
  l_tax,
  l_returnflag,
  l_linestatus,
  l_shipdate,
  l_commitdate,
  l_receiptdate,
  l_shipinstruct,
  l_shipmode,
  l_comment,
  4 AS seq
FROM workspace.replace_tpch.base WHERE l_orderkey % 10 = 3 AND l_linenumber NOT IN (3, 6);
SELECT count(*) AS batch_rows, count(DISTINCT l_orderkey) AS batch_orders FROM workspace.replace_tpch.batch;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_tpch.t_insrep REPLACE USING (l_orderkey) SELECT * FROM workspace.replace_tpch.batch;
INSERT INTO workspace.replace_tpch.timings SELECT 'INSERT REPLACE USING', 3, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MERGE with a delete rule limited to the orders in this batch
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_tpch.t_merge t USING workspace.replace_tpch.batch s
ON t.l_orderkey = s.l_orderkey AND t.l_linenumber = s.l_linenumber
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.l_orderkey % 10 = 3 THEN DELETE;
INSERT INTO workspace.replace_tpch.timings SELECT 'MERGE with delete', 3, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- Plain upsert: no delete rule
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_tpch.t_upsert t USING workspace.replace_tpch.batch s
ON t.l_orderkey = s.l_orderkey AND t.l_linenumber = s.l_linenumber
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
INSERT INTO workspace.replace_tpch.timings SELECT 'plain upsert', 3, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
DELETE FROM workspace.replace_tpch.t_delins WHERE l_orderkey IN (SELECT l_orderkey FROM workspace.replace_tpch.batch);
INSERT INTO workspace.replace_tpch.t_delins SELECT * FROM workspace.replace_tpch.batch;
INSERT INTO workspace.replace_tpch.timings SELECT 'DELETE + INSERT', 3, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_tpch.src SELECT * FROM workspace.replace_tpch.batch;
REFRESH STREAMING TABLE workspace.replace_tpch.inv;
INSERT INTO workspace.replace_tpch.timings SELECT 'REPLACE USING flow', 3, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Correct rows?
-- MAGIC Compare each method with the expected row, worked out from the untouched base table.

-- COMMAND ----------

SELECT 'EXPECTED' AS method, count(*) AS row_count,
  sum(l_quantity + CASE WHEN l_orderkey % 10 IN (1,2,3) THEN l_orderkey % 10 ELSE 0 END) AS total_qty
FROM workspace.replace_tpch.base WHERE NOT (l_orderkey % 10 IN (1,2,3) AND l_linenumber IN (3,6))
UNION ALL
SELECT 'MERGE with delete', count(*), sum(l_quantity) FROM workspace.replace_tpch.t_merge
UNION ALL
SELECT 'plain upsert', count(*), sum(l_quantity) FROM workspace.replace_tpch.t_upsert
UNION ALL
SELECT 'DELETE + INSERT', count(*), sum(l_quantity) FROM workspace.replace_tpch.t_delins
UNION ALL
SELECT 'INSERT REPLACE USING', count(*), sum(l_quantity) FROM workspace.replace_tpch.t_insrep
UNION ALL
SELECT 'REPLACE USING flow', count(*), sum(l_quantity) FROM workspace.replace_tpch.inv

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Timings in seconds (rounds 1 to 3)

-- COMMAND ----------

SELECT method, round(median(seconds), 1) AS median_s, round(min(seconds), 1) AS min_s, round(max(seconds), 1) AS max_s
FROM workspace.replace_tpch.timings WHERE round <= 3 GROUP BY method ORDER BY median_s

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Send round 3 again
-- MAGIC Same rows, same version number. A safe load changes nothing.

-- COMMAND ----------

-- MERGE with a delete rule limited to the orders in this batch
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_tpch.t_merge t USING workspace.replace_tpch.batch s
ON t.l_orderkey = s.l_orderkey AND t.l_linenumber = s.l_linenumber
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.l_orderkey % 10 = 3 THEN DELETE;
INSERT INTO workspace.replace_tpch.timings SELECT 'MERGE with delete', 4, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- Plain upsert: no delete rule
SET VAR t0 = current_timestamp();
MERGE INTO workspace.replace_tpch.t_upsert t USING workspace.replace_tpch.batch s
ON t.l_orderkey = s.l_orderkey AND t.l_linenumber = s.l_linenumber
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
INSERT INTO workspace.replace_tpch.timings SELECT 'plain upsert', 4, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
DELETE FROM workspace.replace_tpch.t_delins WHERE l_orderkey IN (SELECT l_orderkey FROM workspace.replace_tpch.batch);
INSERT INTO workspace.replace_tpch.t_delins SELECT * FROM workspace.replace_tpch.batch;
INSERT INTO workspace.replace_tpch.timings SELECT 'DELETE + INSERT', 4, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_tpch.t_insrep REPLACE USING (l_orderkey) SELECT * FROM workspace.replace_tpch.batch;
INSERT INTO workspace.replace_tpch.timings SELECT 'INSERT REPLACE USING', 4, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_tpch.src SELECT * FROM workspace.replace_tpch.batch;
REFRESH STREAMING TABLE workspace.replace_tpch.inv;
INSERT INTO workspace.replace_tpch.timings SELECT 'REPLACE USING flow', 4, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SELECT 'EXPECTED' AS method, count(*) AS row_count,
  sum(l_quantity + CASE WHEN l_orderkey % 10 IN (1,2,3) THEN l_orderkey % 10 ELSE 0 END) AS total_qty
FROM workspace.replace_tpch.base WHERE NOT (l_orderkey % 10 IN (1,2,3) AND l_linenumber IN (3,6))
UNION ALL
SELECT 'MERGE with delete', count(*), sum(l_quantity) FROM workspace.replace_tpch.t_merge
UNION ALL
SELECT 'plain upsert', count(*), sum(l_quantity) FROM workspace.replace_tpch.t_upsert
UNION ALL
SELECT 'DELETE + INSERT', count(*), sum(l_quantity) FROM workspace.replace_tpch.t_delins
UNION ALL
SELECT 'INSERT REPLACE USING', count(*), sum(l_quantity) FROM workspace.replace_tpch.t_insrep
UNION ALL
SELECT 'REPLACE USING flow', count(*), sum(l_quantity) FROM workspace.replace_tpch.inv

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Add to the lesson register

-- COMMAND ----------

INSERT INTO workspace.learning.lessons REPLACE USING (notebook)
SELECT DATE'2026-12-16' AS lesson_date, '2026-12-16_1438_replace_using_tpch_lineitem' AS notebook, 'REPLACE USING' AS feature, 'done' AS status,
  'TPC-H lineitem, median seconds: ' || concat_ws(', ', sort_array(collect_list(method || ' ' || s))) AS finding
FROM (SELECT method, CAST(round(median(seconds), 1) AS STRING) AS s FROM workspace.replace_tpch.timings WHERE round BETWEEN 1 AND 3 GROUP BY method);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. What each write did
-- MAGIC Rows written and copied, from the Delta history.
-- MAGIC History counts include old files that are listed again with a deletion vector, so they are not rows physically rewritten. See `2026-12-16_1710_replace_using_flows_what_gets_written`.

-- COMMAND ----------

SELECT 'MERGE with delete' AS method, version, operation, operationMetrics
FROM (DESCRIBE HISTORY workspace.replace_tpch.t_merge) WHERE operation NOT IN ('CLONE')
UNION ALL
SELECT 'plain upsert' AS method, version, operation, operationMetrics
FROM (DESCRIBE HISTORY workspace.replace_tpch.t_upsert) WHERE operation NOT IN ('CLONE')
UNION ALL
SELECT 'DELETE + INSERT' AS method, version, operation, operationMetrics
FROM (DESCRIBE HISTORY workspace.replace_tpch.t_delins) WHERE operation NOT IN ('CLONE')
UNION ALL
SELECT 'INSERT REPLACE USING' AS method, version, operation, operationMetrics
FROM (DESCRIBE HISTORY workspace.replace_tpch.t_insrep) WHERE operation NOT IN ('CLONE')
ORDER BY method, version

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 8. Control: is it the shallow clone?
-- MAGIC `INSERT ... REPLACE USING` wrote 29.2M, 26.3M and 23.3M rows in rounds 1 to 3, for batches of about 2.25M. `MERGE` and `DELETE + INSERT` copied none.
-- MAGIC This applies the round 3 batch to a new full copy. First run on 2026-12-16: 29,249,765 rows written, 26,999,781 of them copied.

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_tpch.t_insrep_fresh AS SELECT * FROM workspace.replace_tpch.base;
INSERT INTO workspace.replace_tpch.t_insrep_fresh REPLACE USING (l_orderkey) SELECT * FROM workspace.replace_tpch.batch;
SELECT version, operation, operationMetrics['numCopiedRows'] AS copied, operationMetrics['numDeletedRows'] AS deleted, operationMetrics['numOutputRows'] AS written
FROM (DESCRIBE HISTORY workspace.replace_tpch.t_insrep_fresh) ORDER BY version;
