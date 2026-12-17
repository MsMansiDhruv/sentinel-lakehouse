-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Search optimization: when it does not help
-- MAGIC **Created:** 2026-12-17 · **Table:** `workspace.search_lab.lineitem`, built and indexed in `2026-12-17_1122_search_optimization`
-- MAGIC
-- MAGIC Each search runs three times with the result cache off. Read time and **files read** in Query History.

-- COMMAND ----------

SET use_cached_result = false;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Control: a rare code, 7 characters

-- COMMAND ----------

SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE l_comment LIKE '%RX-4471%';
SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE l_comment LIKE '%RX-4471%';
SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE l_comment LIKE '%RX-4471%';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Too short: 4 characters (the minimum is 5)

-- COMMAND ----------

SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE l_comment LIKE '%4471%';
SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE l_comment LIKE '%4471%';
SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE l_comment LIKE '%4471%';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. A common word

-- COMMAND ----------

SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE l_comment LIKE '%carefully%';
SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE l_comment LIKE '%carefully%';
SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE l_comment LIKE '%carefully%';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Ignoring case with ILIKE

-- COMMAND ----------

SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE l_comment ILIKE '%rx-4471%';
SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE l_comment ILIKE '%rx-4471%';
SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE l_comment ILIKE '%rx-4471%';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Ignoring case by lowering the column

-- COMMAND ----------

SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE lower(l_comment) LIKE '%rx-4471%';
SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE lower(l_comment) LIKE '%rx-4471%';
SELECT count(*) AS matches FROM workspace.search_lab.lineitem WHERE lower(l_comment) LIKE '%rx-4471%';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Has the index caught up with the changed rows?

-- COMMAND ----------

DESCRIBE INDEX workspace.search_lab.`table_5cdeadfc-abf4-4666-a869-606098d8554a_search_index_ngram_l_comment_2167f0d87f2bbafc72b48116e0ccb0dc`;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. What did building the index cost?
-- MAGIC The system table can lag by a few hours.

-- COMMAND ----------

SELECT start_time, end_time, operation_type, operation_status, usage_unit, usage_quantity
FROM system.storage.predictive_optimization_operations_history
WHERE schema_name = 'search_lab'
ORDER BY start_time;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Results
-- MAGIC Free Edition, 2X-Small serverless SQL warehouse (2026.48), 17 December 2026, about 120M rows. Median of 3 runs; files and data from Query History. The table had 33 files.
-- MAGIC
-- MAGIC | Search | Matches | Seconds | Files read | Data read |
-- MAGIC |---|---|---|---|---|
-- MAGIC | `LIKE '%RX-4471%'` | 225 | 1.00 | 6 | 270 MB |
-- MAGIC | `LIKE '%4471%'` (too short) | 225 | 1.05 | 33 | 899 MB |
-- MAGIC | `LIKE '%carefully%'` (common word) | 11,574,728 | 0.99 | 33 | 899 MB |
-- MAGIC | `ILIKE '%rx-4471%'` | 225 | 0.90 | 6 | 270 MB |
-- MAGIC | `lower(l_comment) LIKE '%rx-4471%'` | 225 | 0.90 | 6 | 270 MB |
-- MAGIC
-- MAGIC - Staleness was still 0.0001783 eleven minutes after the change.
-- MAGIC - The cost query failed in Free Edition: the system table was not available.
