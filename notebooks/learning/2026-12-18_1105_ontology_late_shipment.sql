-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Unity Ontology: does a written definition change what Genie answers?
-- MAGIC **Created:** 2026-12-18 · **Data:** `samples.tpch.lineitem` (29,999,795 rows) · **Agent:** a Genie agent on that one table
-- MAGIC
-- MAGIC Ontology Manager went GA on 16 Dec 2026. The idea: write down what a business word means once, and Genie uses it.
-- MAGIC The test: ask "How many late shipments were there in 1996?" before and after a domain defines "late shipment".
-- MAGIC
-- MAGIC ## What was done in the Discover > Ontology screen
-- MAGIC 1. Asked the agent the question with no ontology. Genie guessed a rule (shipped after the commit date) and answered **2,301,814**.
-- MAGIC 2. Created the domain `shipping_delivery` ("Shipping and Delivery") with this description: *late shipment = receipt date after commit date; year is the year of the receipt date.*
-- MAGIC 3. Attached the agent to the domain (the tag `shipping_delivery` was assigned to the agent).
-- MAGIC 4. Asked the same question in a new chat, twice. Both answers: **2,887,558**, "receipt date after the committed date".
-- MAGIC
-- MAGIC Not tested: a page in the ontology, the effect of removing the domain again (no control run), other questions.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Check the three numbers with plain SQL

-- COMMAND ----------

SELECT 'A: shipdate > commitdate, year of shipdate (Genie before)' AS definition, count(*) AS n
FROM samples.tpch.lineitem WHERE year(l_shipdate) = 1996 AND l_shipdate > l_commitdate
UNION ALL
SELECT 'B: receiptdate > commitdate, year of receiptdate (what the domain says)', count(*)
FROM samples.tpch.lineitem WHERE year(l_receiptdate) = 1996 AND l_receiptdate > l_commitdate
UNION ALL
SELECT 'C: receiptdate > commitdate, year of shipdate (Genie after)', count(*)
FROM samples.tpch.lineitem WHERE year(l_shipdate) = 1996 AND l_receiptdate > l_commitdate;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Results (Free Edition, 18 Dec 2026)
-- MAGIC | Definition | Rows |
-- MAGIC |---|---|
-- MAGIC | A: shipped after commit, year of ship date (Genie before) | 2,301,814 |
-- MAGIC | B: received after commit, year of receipt date (what the domain says) | 2,887,030 |
-- MAGIC | C: received after commit, year of ship date (Genie after) | 2,887,558 |
-- MAGIC
-- MAGIC - The ontology changed the rule Genie used for "late": from ship date to receipt date.
-- MAGIC - Genie ignored the second half of the definition (year from the receipt date). It is 528 rows (0.02%) off B, against about 585,000 for the earlier guess.
-- MAGIC - One question, one agent, two runs after the change that agreed. This shows an effect, not a measured accuracy.
-- MAGIC - The domain stays at "Draft" status. Whether publishing or certifying it changes the answer is untested.
-- MAGIC - Databricks' own benchmark claims (91% vs 45% and 58%) were not tested here.
