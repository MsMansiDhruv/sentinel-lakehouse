-- Databricks notebook source
-- MAGIC %md
-- MAGIC # REPLACE USING flows: one order, step by step
-- MAGIC Before a rerun, drop the tables `walk` and `walk_src`.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.replace_flow;
CREATE TABLE workspace.replace_flow.walk_src AS
SELECT l_orderkey AS order_id, l_linenumber AS line_no, CAST(l_quantity AS INT) AS quantity, 1 AS version
FROM samples.tpch.lineitem WHERE l_orderkey IN (1, 2) AND l_linenumber <= 3;

-- COMMAND ----------

-- Step 1: create the flow. order_id is the key, version says which list is newer
CREATE OR REFRESH STREAMING TABLE workspace.replace_flow.walk
FLOW REPLACE USING (order_id) SEQUENCE BY version BY NAME
SELECT * FROM STREAM(workspace.replace_flow.walk_src);
SELECT * FROM workspace.replace_flow.walk ORDER BY order_id, line_no;

-- COMMAND ----------

-- Step 2: order 1 is sent again with only 2 lines. Order 3 is new
INSERT INTO workspace.replace_flow.walk_src VALUES (1,1,50,2), (1,2,60,2), (3,1,70,2);
REFRESH STREAMING TABLE workspace.replace_flow.walk;
SELECT * FROM workspace.replace_flow.walk ORDER BY order_id, line_no;

-- COMMAND ----------

-- Step 3: an old list for order 1 arrives late
INSERT INTO workspace.replace_flow.walk_src VALUES (1,1,999,1), (1,2,999,1), (1,3,999,1);
REFRESH STREAMING TABLE workspace.replace_flow.walk;
SELECT * FROM workspace.replace_flow.walk ORDER BY order_id, line_no;

-- COMMAND ----------

-- Step 4: version 2 of order 1 is sent a second time
INSERT INTO workspace.replace_flow.walk_src VALUES (1,1,50,2), (1,2,60,2);
REFRESH STREAMING TABLE workspace.replace_flow.walk;
SELECT * FROM workspace.replace_flow.walk ORDER BY order_id, line_no;

-- COMMAND ----------

-- Step 5: a newer list for order 1
INSERT INTO workspace.replace_flow.walk_src VALUES (1,1,50,3), (1,2,60,3);
REFRESH STREAMING TABLE workspace.replace_flow.walk;
SELECT * FROM workspace.replace_flow.walk ORDER BY order_id, line_no;

-- COMMAND ----------

-- Step 6: version 3 is sent again, but we check the source first
INSERT INTO workspace.replace_flow.walk_src
SELECT * FROM VALUES (1,1,50,3), (1,2,60,3) AS new(order_id, line_no, quantity, version)
WHERE NOT EXISTS (SELECT 1 FROM workspace.replace_flow.walk_src s
                  WHERE s.order_id = new.order_id AND s.version = new.version);
REFRESH STREAMING TABLE workspace.replace_flow.walk;
SELECT * FROM workspace.replace_flow.walk ORDER BY order_id, line_no;
