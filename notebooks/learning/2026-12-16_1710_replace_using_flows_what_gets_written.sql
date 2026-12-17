-- Databricks notebook source
-- MAGIC %md
-- MAGIC # REPLACE USING flow: what does a change really write?
-- MAGIC We change the orders with keys up to 30,000 (30,209 rows) in a 30 million row table, then compare the table history with the files on disk.
-- MAGIC Before a rerun, drop the two tables `proof` and `proof_src`.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.replace_flow;
CREATE TABLE workspace.replace_flow.proof_src AS SELECT *, 1 AS seq FROM samples.tpch.lineitem;

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE workspace.replace_flow.proof
FLOW REPLACE USING (l_orderkey) SEQUENCE BY seq BY NAME
SELECT * FROM STREAM(workspace.replace_flow.proof_src);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Files after the first load

-- COMMAND ----------

SELECT substr(_metadata.file_name, 1, 24) AS file,
       _metadata.file_size AS bytes,
       date_format(_metadata.file_modification_time, 'HH:mm:ss') AS file_written_at,
       count(*) AS live_rows
FROM workspace.replace_flow.proof
GROUP BY ALL
ORDER BY file_written_at, file;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Change the orders with keys up to 30,000

-- COMMAND ----------

INSERT INTO workspace.replace_flow.proof_src SELECT *, 2 AS seq FROM samples.tpch.lineitem WHERE l_orderkey <= 30000;

-- COMMAND ----------

REFRESH STREAMING TABLE workspace.replace_flow.proof;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. What the table history says

-- COMMAND ----------

SELECT version,
       operationMetrics['numOutputRows'] AS rows_written_says_history,
       operationMetrics['numCopiedRows'] AS rows_copied_says_history,
       operationMetrics['numOutputBytes'] AS bytes_says_history,
       operationMetrics['numDeletionVectorsAdded'] AS deletion_vectors_added
FROM (DESCRIBE HISTORY workspace.replace_flow.proof)
WHERE operation = 'WRITE'
ORDER BY version;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. What is on disk
-- MAGIC Compare names, sizes and write times with step 1.

-- COMMAND ----------

SELECT substr(_metadata.file_name, 1, 24) AS file,
       _metadata.file_size AS bytes,
       date_format(_metadata.file_modification_time, 'HH:mm:ss') AS file_written_at,
       count(*) AS live_rows
FROM workspace.replace_flow.proof
GROUP BY ALL
ORDER BY file_written_at, file;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## How to read it
-- MAGIC The original files keep their names, sizes and write times. Only the changed rows are in a new file, and the old copies are marked deleted with deletion vectors.
-- MAGIC The history's *rows written* and *rows copied* also count the old files that are listed again with a deletion vector. They are not rows physically rewritten.
