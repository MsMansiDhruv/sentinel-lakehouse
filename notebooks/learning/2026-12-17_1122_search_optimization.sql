-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Search optimization: does search stay fast while the table changes?
-- MAGIC **Created:** 2026-12-17 · **Data:** `samples.tpch.lineitem` · **Schema:** `workspace.search_lab`
-- MAGIC
-- MAGIC Search optimization indexes a text column so a `LIKE` search can skip files. It went generally available on 17 December 2026.
-- MAGIC
-- MAGIC Needs Databricks Runtime 19+ compute, a managed table with row tracking and liquid clustering (or partitions), and predictive optimization on.
-- MAGIC Streaming tables are not supported, so this uses a normal table updated with `INSERT ... REPLACE USING`.
-- MAGIC
-- MAGIC TPC-H sample data with a planted code. Not a TPC benchmark.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Can this workspace run it?

-- COMMAND ----------

SELECT current_version().dbsql_version AS dbsql_version, current_version().dbr_version AS dbr_version;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Build the table
-- MAGIC Four copies of `lineitem` (about 120M rows) in small files, so there are files to skip. A code, `RX-4471`, is added to the comment of a few neighbouring orders. This is the needle we search for.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.search_lab;

CREATE OR REPLACE TABLE workspace.search_lab.lineitem
CLUSTER BY (l_orderkey)
TBLPROPERTIES ('delta.enableRowTracking' = 'true', 'delta.targetFileSize' = '32mb')
AS SELECT l_orderkey + 30000000 * copy AS l_orderkey, l_linenumber, l_quantity,
          CASE WHEN copy = 0 AND l_orderkey BETWEEN 1000000 AND 1000200 THEN concat(l_comment, ' RX-4471') ELSE l_comment END AS l_comment
FROM samples.tpch.lineitem CROSS JOIN (SELECT explode(sequence(0, 3)) AS copy);

-- COMMAND ----------

SELECT count(*) AS row_count, count_if(l_comment LIKE '%RX-4471%') AS needle_rows FROM workspace.search_lab.lineitem;

-- COMMAND ----------

DESCRIBE TABLE EXTENDED workspace.search_lab.lineitem;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Before: search without an index
-- MAGIC The result cache is off. Run the search three times, and note the time and **files read** in the query profile.

-- COMMAND ----------

SET use_cached_result = false;

-- COMMAND ----------

SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE l_comment LIKE '%RX-4471%';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Turn search optimization on

-- COMMAND ----------

ALTER TABLE workspace.search_lab.lineitem ALTER COLUMN l_comment ENABLE SEARCH OPTIMIZATION SUBSTRING;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC The index builds in the background. In our run it was still empty after 8 minutes and ready when checked at 54 minutes.
-- MAGIC Find its name under `# Indexes` below, then run DESCRIBE INDEX workspace.search_lab.<index_name>, with the name in backticks.
-- MAGIC `Staleness Percentage` is the share of the table the index does not cover: 100 means none, 0 means all.
-- MAGIC Wait for 0 before going on.

-- COMMAND ----------

DESCRIBE TABLE EXTENDED workspace.search_lab.lineitem;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. After: the same search
-- MAGIC Three runs again. Compare time and files read with section 3. If the warehouse has restarted, ignore the first run.

-- COMMAND ----------

SET use_cached_result = false;

-- COMMAND ----------

SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE l_comment LIKE '%RX-4471%';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Change the table, then search straight away
-- MAGIC Orders 2,000,000 to 2,000,200 are resent with a new code, `RX-9002`, on every line.

-- COMMAND ----------

INSERT INTO workspace.search_lab.lineitem REPLACE USING (l_orderkey)
SELECT l_orderkey, l_linenumber, l_quantity, concat(l_comment, ' RX-9002') AS l_comment
FROM samples.tpch.lineitem
WHERE l_orderkey BETWEEN 2000000 AND 2000200;

-- COMMAND ----------

SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE l_comment LIKE '%RX-9002%';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Run `DESCRIBE INDEX` again now, and later. Note the staleness, time and files read.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Results
-- MAGIC Free Edition, 2X-Small serverless SQL warehouse (2026.48), 17 December 2026. 119,999,180 rows, about 1.2 GB.
-- MAGIC
-- MAGIC | Search | Matches | Seconds | Files read | Data read |
-- MAGIC |---|---|---|---|---|
-- MAGIC | Before the index (median of 3) | 225 | 0.99 | 32 | 899 MB |
-- MAGIC | With the index (median of 3) | 225 | 0.84 | 5 | 270 MB |
-- MAGIC | Straight after changing 214 rows (first run) | 214 | 1.99 | 5 | 261 MB |
-- MAGIC | Same, next two runs | 214 | 0.95, 0.81 | | |
-- MAGIC
-- MAGIC - The index took 780.5 MiB, about two thirds of the table's size.
-- MAGIC - After the change, `Staleness Percentage` was 0.0001783, which is 214 of 119,999,180 rows. The answer was still complete.
-- MAGIC - Time improved much less than files read. This is one small table, one warehouse and a planted code, so it is not a general speed result.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Clean up
-- MAGIC `DROP SCHEMA workspace.search_lab CASCADE;`
