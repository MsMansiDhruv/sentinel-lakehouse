-- Databricks notebook source
-- MAGIC %md
-- MAGIC # REPLACE USING flow: history counts and file layout
-- MAGIC An exploration, followed up by `2026-12-16_1710_replace_using_flows_what_gets_written`. History counts include old files that are listed again with a deletion vector, so they are not rows physically rewritten. See `2026-12-16_1710_replace_using_flows_what_gets_written`.
-- MAGIC The same orders (keys up to 30,000, 30,209 rows) are changed twice. After each change we check the table history and which files hold those orders.
-- MAGIC Before a rerun, drop the two tables `layout` and `layout_src`.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.replace_flow;
CREATE TABLE workspace.replace_flow.layout_src AS SELECT *, 1 AS seq FROM samples.tpch.lineitem;

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE workspace.replace_flow.layout
FLOW REPLACE USING (l_orderkey) SEQUENCE BY seq BY NAME
SELECT * FROM STREAM(workspace.replace_flow.layout_src);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Before any change: which files hold the orders?

-- COMMAND ----------

SELECT _metadata.file_name AS file,
       count(*) AS row_count,
       count_if(l_orderkey <= 30000) AS rows_for_changed_orders,
       min(l_orderkey) AS min_key,
       max(l_orderkey) AS max_key
FROM workspace.replace_flow.layout
GROUP BY 1
ORDER BY min_key;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Change 1: orders with keys up to 30,000

-- COMMAND ----------

INSERT INTO workspace.replace_flow.layout_src SELECT *, 2 AS seq FROM samples.tpch.lineitem WHERE l_orderkey <= 30000;

-- COMMAND ----------

REFRESH STREAMING TABLE workspace.replace_flow.layout;

-- COMMAND ----------

SELECT version, operation,
       operationMetrics['numCopiedRows'] AS copied,
       operationMetrics['numOutputRows'] AS written,
       operationMetrics['numRemovedFiles'] AS removed_files
FROM (DESCRIBE HISTORY workspace.replace_flow.layout)
WHERE operation = 'WRITE'
ORDER BY version;

-- COMMAND ----------

SELECT _metadata.file_name AS file,
       count(*) AS row_count,
       count_if(l_orderkey <= 30000) AS rows_for_changed_orders,
       min(l_orderkey) AS min_key,
       max(l_orderkey) AS max_key
FROM workspace.replace_flow.layout
GROUP BY 1
ORDER BY min_key;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Change 2: the same orders again, now in their own file

-- COMMAND ----------

INSERT INTO workspace.replace_flow.layout_src SELECT *, 3 AS seq FROM samples.tpch.lineitem WHERE l_orderkey <= 30000;

-- COMMAND ----------

REFRESH STREAMING TABLE workspace.replace_flow.layout;

-- COMMAND ----------

SELECT version, operation,
       operationMetrics['numCopiedRows'] AS copied,
       operationMetrics['numOutputRows'] AS written,
       operationMetrics['numRemovedFiles'] AS removed_files
FROM (DESCRIBE HISTORY workspace.replace_flow.layout)
WHERE operation = 'WRITE'
ORDER BY version;

-- COMMAND ----------

SELECT _metadata.file_name AS file,
       count(*) AS row_count,
       count_if(l_orderkey <= 30000) AS rows_for_changed_orders,
       min(l_orderkey) AS min_key,
       max(l_orderkey) AS max_key
FROM workspace.replace_flow.layout
GROUP BY 1
ORDER BY min_key;
