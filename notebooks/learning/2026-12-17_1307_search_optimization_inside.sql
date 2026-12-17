-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Search optimization: what happens inside
-- MAGIC **Created:** 2026-12-17 · **Table:** `workspace.search_lab.lineitem`, built and indexed in `2026-12-17_1122_search_optimization`
-- MAGIC
-- MAGIC The documentation says which searches are accelerated, not what the index holds. These cells look for ourselves.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Which files really hold the lot code?

-- COMMAND ----------

SELECT _metadata.file_name AS data_file, count(*) AS matching_notes
FROM workspace.search_lab.lineitem
WHERE l_comment LIKE '%RX-4471%'
GROUP BY ALL
ORDER BY data_file;

-- COMMAND ----------

DESCRIBE DETAIL workspace.search_lab.lineitem;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. The 5-character pieces of the search text
-- MAGIC An illustration of an n-gram: every run of 5 characters.

-- COMMAND ----------

SELECT position, substr('RX-4471', position, 5) AS piece
FROM (SELECT explode(sequence(1, length('RX-4471') - 4)) AS position);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Can we open the index?
-- MAGIC The name comes from `DESCRIBE INDEX`. It is an internal object, so this may be refused.

-- COMMAND ----------

DESCRIBE TABLE EXTENDED workspace.search_lab.`table_5cdeadfc-abf4-4666-a869-606098d8554a_search_index_ngram_l_comment_2167f0d87f2bbafc72b48116e0ccb0dc`;

-- COMMAND ----------

SELECT * FROM workspace.search_lab.`table_5cdeadfc-abf4-4666-a869-606098d8554a_search_index_ngram_l_comment_2167f0d87f2bbafc72b48116e0ccb0dc` LIMIT 20;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Results, 17 December 2026
-- MAGIC | Question | What we saw |
-- MAGIC |---|---|
-- MAGIC | Files holding `RX-4471` | 1 (all 225 notes) |
-- MAGIC | Files the indexed search opened | 6 of 33, 256 MB, 231 rows read |
-- MAGIC | Can the index be described as a table? | No: `TABLE_OR_VIEW_NOT_FOUND` |
-- MAGIC
-- MAGIC - The index narrows the read to some files; it does not point at the rows.
-- MAGIC - The code was planted on neighbouring orders, so the matches landed together. That is a friendly case for skipping.
-- MAGIC - The 5-character pieces above illustrate a general n-gram index. The real format is not published.
