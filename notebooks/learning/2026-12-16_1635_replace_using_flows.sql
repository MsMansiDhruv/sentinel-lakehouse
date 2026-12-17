-- Databricks notebook source
-- MAGIC %md
-- MAGIC # REPLACE USING flows: example first, then benchmarks
-- MAGIC **Created:** 2026-12-16 16:35 · **Data:** `samples.tpch.lineitem` · **Schema:** `workspace.replace_flow`
-- MAGIC
-- MAGIC Each step appends to a source table, refreshes the flow and reads the target. TPC-H sample data, not a TPC benchmark.
-- MAGIC To run again, first run `DROP SCHEMA workspace.replace_flow CASCADE;`

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part 1: how it works, on a few order lines
-- MAGIC The key is `order_id`. The version is `seq`.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.replace_flow;
CREATE TABLE workspace.replace_flow.demo_src AS
SELECT l_orderkey AS order_id, l_linenumber AS line, CAST(l_quantity AS INT) AS qty, 1 AS seq
FROM samples.tpch.lineitem WHERE l_orderkey IN (1, 2, 3) AND l_linenumber <= 3;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 1: create the flow and load version 1

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE workspace.replace_flow.demo
FLOW REPLACE USING (order_id) SEQUENCE BY seq BY NAME
SELECT * FROM STREAM(workspace.replace_flow.demo_src);
SELECT order_id, line, qty, seq FROM workspace.replace_flow.demo ORDER BY order_id, line, seq;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 2: order 1 is resent without line 3, and order 4 is new
-- MAGIC Version 2.

-- COMMAND ----------

INSERT INTO workspace.replace_flow.demo_src VALUES (1, 1, 50, 2), (1, 2, 60, 2), (4, 1, 70, 2);
REFRESH STREAMING TABLE workspace.replace_flow.demo;
SELECT order_id, line, qty, seq FROM workspace.replace_flow.demo ORDER BY order_id, line, seq;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 3: an old version of order 1 arrives late
-- MAGIC Version 1 again, with quantity 999.

-- COMMAND ----------

INSERT INTO workspace.replace_flow.demo_src VALUES (1, 1, 999, 1), (1, 3, 999, 1);
REFRESH STREAMING TABLE workspace.replace_flow.demo;
SELECT order_id, line, qty, seq FROM workspace.replace_flow.demo ORDER BY order_id, line, seq;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 4: the current version is sent twice
-- MAGIC Version 2 of order 1 again.

-- COMMAND ----------

INSERT INTO workspace.replace_flow.demo_src VALUES (1, 1, 50, 2), (1, 2, 60, 2);
REFRESH STREAMING TABLE workspace.replace_flow.demo;
SELECT order_id, line, qty, seq FROM workspace.replace_flow.demo ORDER BY order_id, line, seq;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 5: clean up by sending a higher version
-- MAGIC Version 3 of order 1.

-- COMMAND ----------

INSERT INTO workspace.replace_flow.demo_src VALUES (1, 1, 50, 3), (1, 2, 60, 3);
REFRESH STREAMING TABLE workspace.replace_flow.demo;
SELECT order_id, line, qty, seq FROM workspace.replace_flow.demo ORDER BY order_id, line, seq;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 6: guard the append
-- MAGIC Append only versions the source does not hold yet. Version 3 is sent again.

-- COMMAND ----------

INSERT INTO workspace.replace_flow.demo_src
SELECT * FROM VALUES (1, 1, 50, 3), (1, 2, 60, 3) AS b(order_id, line, qty, seq)
WHERE NOT EXISTS (SELECT 1 FROM workspace.replace_flow.demo_src s WHERE s.order_id = b.order_id AND s.seq = b.seq);
REFRESH STREAMING TABLE workspace.replace_flow.demo;
SELECT order_id, line, qty, seq FROM workspace.replace_flow.demo ORDER BY order_id, line, seq;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part 2: benchmarks on all of `lineitem`
-- MAGIC Each timing covers the refresh only. The append to the source is not timed.

-- COMMAND ----------

CREATE TABLE workspace.replace_flow.bench_src AS SELECT *, 1 AS seq FROM samples.tpch.lineitem;
CREATE TABLE workspace.replace_flow.timings (step STRING, round INT, batch_rows BIGINT, seconds DOUBLE);

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE t0 TIMESTAMP;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### First load

-- COMMAND ----------

SET VAR t0 = current_timestamp();
CREATE OR REFRESH STREAMING TABLE workspace.replace_flow.bench
FLOW REPLACE USING (l_orderkey) SEQUENCE BY seq BY NAME
SELECT * FROM STREAM(workspace.replace_flow.bench_src);
INSERT INTO workspace.replace_flow.timings SELECT 'first load', 1, (SELECT count(*) FROM workspace.replace_flow.bench_src), timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Refresh with nothing new
-- MAGIC This is the fixed cost of one update.

-- COMMAND ----------

SET VAR t0 = current_timestamp();
REFRESH STREAMING TABLE workspace.replace_flow.bench;
INSERT INTO workspace.replace_flow.timings SELECT 'refresh, nothing new', 1, 0, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
REFRESH STREAMING TABLE workspace.replace_flow.bench;
INSERT INTO workspace.replace_flow.timings SELECT 'refresh, nothing new', 2, 0, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
REFRESH STREAMING TABLE workspace.replace_flow.bench;
INSERT INTO workspace.replace_flow.timings SELECT 'refresh, nothing new', 3, 0, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Batches holding 0.1% of orders

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_flow.batch AS
SELECT l_orderkey, l_partkey, l_suppkey, l_linenumber, CAST(l_quantity + 1 AS DECIMAL(18,2)) AS l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment, 2 AS seq
FROM samples.tpch.lineitem WHERE l_orderkey % 1000 = 1 AND l_linenumber NOT IN (3, 6);
INSERT INTO workspace.replace_flow.bench_src SELECT * FROM workspace.replace_flow.batch;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
REFRESH STREAMING TABLE workspace.replace_flow.bench;
INSERT INTO workspace.replace_flow.timings SELECT '0.1% of orders', 1, (SELECT count(*) FROM workspace.replace_flow.batch), timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_flow.batch AS
SELECT l_orderkey, l_partkey, l_suppkey, l_linenumber, CAST(l_quantity + 2 AS DECIMAL(18,2)) AS l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment, 3 AS seq
FROM samples.tpch.lineitem WHERE l_orderkey % 1000 = 2 AND l_linenumber NOT IN (3, 6);
INSERT INTO workspace.replace_flow.bench_src SELECT * FROM workspace.replace_flow.batch;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
REFRESH STREAMING TABLE workspace.replace_flow.bench;
INSERT INTO workspace.replace_flow.timings SELECT '0.1% of orders', 2, (SELECT count(*) FROM workspace.replace_flow.batch), timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_flow.batch AS
SELECT l_orderkey, l_partkey, l_suppkey, l_linenumber, CAST(l_quantity + 3 AS DECIMAL(18,2)) AS l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment, 4 AS seq
FROM samples.tpch.lineitem WHERE l_orderkey % 1000 = 3 AND l_linenumber NOT IN (3, 6);
INSERT INTO workspace.replace_flow.bench_src SELECT * FROM workspace.replace_flow.batch;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
REFRESH STREAMING TABLE workspace.replace_flow.bench;
INSERT INTO workspace.replace_flow.timings SELECT '0.1% of orders', 3, (SELECT count(*) FROM workspace.replace_flow.batch), timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Batches holding 1% of orders

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_flow.batch AS
SELECT l_orderkey, l_partkey, l_suppkey, l_linenumber, CAST(l_quantity + 1 AS DECIMAL(18,2)) AS l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment, 5 AS seq
FROM samples.tpch.lineitem WHERE l_orderkey % 100 = 1 AND l_linenumber NOT IN (3, 6);
INSERT INTO workspace.replace_flow.bench_src SELECT * FROM workspace.replace_flow.batch;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
REFRESH STREAMING TABLE workspace.replace_flow.bench;
INSERT INTO workspace.replace_flow.timings SELECT '1% of orders', 1, (SELECT count(*) FROM workspace.replace_flow.batch), timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_flow.batch AS
SELECT l_orderkey, l_partkey, l_suppkey, l_linenumber, CAST(l_quantity + 2 AS DECIMAL(18,2)) AS l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment, 6 AS seq
FROM samples.tpch.lineitem WHERE l_orderkey % 100 = 2 AND l_linenumber NOT IN (3, 6);
INSERT INTO workspace.replace_flow.bench_src SELECT * FROM workspace.replace_flow.batch;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
REFRESH STREAMING TABLE workspace.replace_flow.bench;
INSERT INTO workspace.replace_flow.timings SELECT '1% of orders', 2, (SELECT count(*) FROM workspace.replace_flow.batch), timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_flow.batch AS
SELECT l_orderkey, l_partkey, l_suppkey, l_linenumber, CAST(l_quantity + 3 AS DECIMAL(18,2)) AS l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment, 7 AS seq
FROM samples.tpch.lineitem WHERE l_orderkey % 100 = 3 AND l_linenumber NOT IN (3, 6);
INSERT INTO workspace.replace_flow.bench_src SELECT * FROM workspace.replace_flow.batch;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
REFRESH STREAMING TABLE workspace.replace_flow.bench;
INSERT INTO workspace.replace_flow.timings SELECT '1% of orders', 3, (SELECT count(*) FROM workspace.replace_flow.batch), timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Batches holding 10% of orders

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_flow.batch AS
SELECT l_orderkey, l_partkey, l_suppkey, l_linenumber, CAST(l_quantity + 1 AS DECIMAL(18,2)) AS l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment, 8 AS seq
FROM samples.tpch.lineitem WHERE l_orderkey % 10 = 1 AND l_linenumber NOT IN (3, 6);
INSERT INTO workspace.replace_flow.bench_src SELECT * FROM workspace.replace_flow.batch;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
REFRESH STREAMING TABLE workspace.replace_flow.bench;
INSERT INTO workspace.replace_flow.timings SELECT '10% of orders', 1, (SELECT count(*) FROM workspace.replace_flow.batch), timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_flow.batch AS
SELECT l_orderkey, l_partkey, l_suppkey, l_linenumber, CAST(l_quantity + 2 AS DECIMAL(18,2)) AS l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment, 9 AS seq
FROM samples.tpch.lineitem WHERE l_orderkey % 10 = 2 AND l_linenumber NOT IN (3, 6);
INSERT INTO workspace.replace_flow.bench_src SELECT * FROM workspace.replace_flow.batch;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
REFRESH STREAMING TABLE workspace.replace_flow.bench;
INSERT INTO workspace.replace_flow.timings SELECT '10% of orders', 2, (SELECT count(*) FROM workspace.replace_flow.batch), timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.replace_flow.batch AS
SELECT l_orderkey, l_partkey, l_suppkey, l_linenumber, CAST(l_quantity + 3 AS DECIMAL(18,2)) AS l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment, 10 AS seq
FROM samples.tpch.lineitem WHERE l_orderkey % 10 = 3 AND l_linenumber NOT IN (3, 6);
INSERT INTO workspace.replace_flow.bench_src SELECT * FROM workspace.replace_flow.batch;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
REFRESH STREAMING TABLE workspace.replace_flow.bench;
INSERT INTO workspace.replace_flow.timings SELECT '10% of orders', 3, (SELECT count(*) FROM workspace.replace_flow.batch), timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Correct rows after nine batches

-- COMMAND ----------

SELECT 'expected: latest version of each order' AS what, count(*) AS row_count, sum(l_quantity) AS total_qty
FROM (SELECT DISTINCT l_orderkey, l_linenumber, l_quantity, seq FROM workspace.replace_flow.bench_src
      QUALIFY seq = max(seq) OVER (PARTITION BY l_orderkey))
UNION ALL
SELECT 'flow table', count(*), sum(l_quantity) FROM workspace.replace_flow.bench;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### A late batch: version 1 with a wrong quantity

-- COMMAND ----------

INSERT INTO workspace.replace_flow.bench_src
SELECT l_orderkey, l_partkey, l_suppkey, l_linenumber, CAST(999 AS DECIMAL(18,2)) AS l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment, 1 AS seq
FROM samples.tpch.lineitem WHERE l_orderkey % 1000 = 1;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
REFRESH STREAMING TABLE workspace.replace_flow.bench;
INSERT INTO workspace.replace_flow.timings SELECT 'late batch', 1, (SELECT count(*) FROM samples.tpch.lineitem WHERE l_orderkey % 1000 = 1), timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SELECT 'expected: latest version of each order' AS what, count(*) AS row_count, sum(l_quantity) AS total_qty
FROM (SELECT DISTINCT l_orderkey, l_linenumber, l_quantity, seq FROM workspace.replace_flow.bench_src
      QUALIFY seq = max(seq) OVER (PARTITION BY l_orderkey))
UNION ALL
SELECT 'flow table', count(*), sum(l_quantity) FROM workspace.replace_flow.bench;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Last batch again, with the guard
-- MAGIC The first timing is the guarded append itself.

-- COMMAND ----------

SET VAR t0 = current_timestamp();
INSERT INTO workspace.replace_flow.bench_src SELECT * FROM workspace.replace_flow.batch b
WHERE NOT EXISTS (SELECT 1 FROM workspace.replace_flow.bench_src s WHERE s.l_orderkey = b.l_orderkey AND s.seq = b.seq);
INSERT INTO workspace.replace_flow.timings SELECT 'guarded append', 1, (SELECT count(*) FROM workspace.replace_flow.batch), timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
REFRESH STREAMING TABLE workspace.replace_flow.bench;
INSERT INTO workspace.replace_flow.timings SELECT 'refresh after guarded append', 1, 0, timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SELECT 'expected: latest version of each order' AS what, count(*) AS row_count, sum(l_quantity) AS total_qty
FROM (SELECT DISTINCT l_orderkey, l_linenumber, l_quantity, seq FROM workspace.replace_flow.bench_src
      QUALIFY seq = max(seq) OVER (PARTITION BY l_orderkey))
UNION ALL
SELECT 'flow table', count(*), sum(l_quantity) FROM workspace.replace_flow.bench;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Last batch again, without the guard

-- COMMAND ----------

INSERT INTO workspace.replace_flow.bench_src SELECT * FROM workspace.replace_flow.batch;

-- COMMAND ----------

SET VAR t0 = current_timestamp();
REFRESH STREAMING TABLE workspace.replace_flow.bench;
INSERT INTO workspace.replace_flow.timings SELECT 'resend without guard', 1, (SELECT count(*) FROM workspace.replace_flow.batch), timestampdiff(MILLISECOND, t0, current_timestamp()) / 1000.0;

-- COMMAND ----------

SELECT 'expected: latest version of each order' AS what, count(*) AS row_count, sum(l_quantity) AS total_qty
FROM (SELECT DISTINCT l_orderkey, l_linenumber, l_quantity, seq FROM workspace.replace_flow.bench_src
      QUALIFY seq = max(seq) OVER (PARTITION BY l_orderkey))
UNION ALL
SELECT 'flow table', count(*), sum(l_quantity) FROM workspace.replace_flow.bench;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Timings in seconds

-- COMMAND ----------

SELECT step, max(batch_rows) AS batch_rows, round(median(seconds), 1) AS median_s,
       round(min(seconds), 1) AS min_s, round(max(seconds), 1) AS max_s
FROM workspace.replace_flow.timings GROUP BY step ORDER BY batch_rows, step;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### What each update wrote

-- COMMAND ----------

SELECT version, operation, operationMetrics FROM (DESCRIBE HISTORY workspace.replace_flow.bench) ORDER BY version;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part 3: does `SELECT DISTINCT` in the flow stop duplicates?
-- MAGIC Last, so a failure here blocks nothing above.

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE workspace.replace_flow.demo_distinct
FLOW REPLACE USING (order_id) SEQUENCE BY seq BY NAME
SELECT DISTINCT * FROM STREAM(workspace.replace_flow.demo_src);
SELECT order_id, line, qty, seq FROM workspace.replace_flow.demo_distinct ORDER BY order_id, line, seq;

-- COMMAND ----------

INSERT INTO workspace.replace_flow.demo_src VALUES (1, 1, 50, 3), (1, 2, 60, 3);
REFRESH STREAMING TABLE workspace.replace_flow.demo_distinct;
SELECT order_id, line, qty, seq FROM workspace.replace_flow.demo_distinct ORDER BY order_id, line, seq;
