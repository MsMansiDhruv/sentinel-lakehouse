-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Metric view or ontology text: what makes Genie consistent?
-- MAGIC **Created:** 2026-12-18 · **Data:** `samples.tpch.lineitem` · **Agent:** a Genie agent, same one for every run
-- MAGIC
-- MAGIC The earlier test (`2026-12-18_1105_ontology_late_shipment`) gave odd results: Genie used half of a written definition.
-- MAGIC This test uses one exact rule and separates the three things that carry it.
-- MAGIC
-- MAGIC **The rule (net revenue):** extended price x (1 - discount) x (1 + tax), returned lines (`l_returnflag = 'R'`) left out, dated by the year of `l_receiptdate`.
-- MAGIC
-- MAGIC **Question asked in a fresh chat each time:** "What was the net revenue in 1996?"

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. The metric view: the rule written once, exactly

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.ontology_lab;

-- COMMAND ----------

CREATE OR REPLACE VIEW workspace.ontology_lab.lineitem_metrics WITH METRICS LANGUAGE YAML AS $$
version: 1.1
comment: "Billing metrics on TPC-H line items"
source: samples.tpch.lineitem
dimensions: [{name: receipt_year, expr: "year(l_receiptdate)", comment: "Calendar year the customer received the goods"}]
measures: [{name: net_revenue, expr: "SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) FILTER (WHERE l_returnflag <> 'R')", comment: "Billed amount after discount and tax, excluding returned lines"}]
$$;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Check: the metric view against plain SQL, and against what Genie said without it

-- COMMAND ----------

SELECT 'metric view' AS source, MEASURE(net_revenue) AS net_revenue
FROM workspace.ontology_lab.lineitem_metrics WHERE receipt_year = 1996
UNION ALL
SELECT 'plain SQL, the rule', SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax))
FROM samples.tpch.lineitem WHERE year(l_receiptdate) = 1996 AND l_returnflag <> 'R'
UNION ALL
SELECT 'plain SQL, what Genie said with only the table', SUM(l_extendedprice * (1 - l_discount))
FROM samples.tpch.lineitem WHERE year(l_shipdate) = 1996;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Results (Free Edition, 18 Dec 2026)
-- MAGIC Each row is a different setup of the same Genie agent. Every answer comes from a fresh chat with the same question.
-- MAGIC
-- MAGIC | Setup | Fresh chats | Answer |
-- MAGIC |---|---|---|
-- MAGIC | Table only | 3 | $165,864,348,134.40 every time (discount only, returns included, ship year) |
-- MAGIC | Table + ontology domain with the rule + published page | 4 | $165.86B every time, so no change |
-- MAGIC | Table + metric view + ontology domain + page | 4 | $172.47B every time |
-- MAGIC | Table + metric view only (domain and page removed) | 4 | about $172.47B every time (one answer showed a rounded $172.5B) |
-- MAGIC
-- MAGIC - The rule in the metric view gives $172,467,039,058.65 by plain SQL.
-- MAGIC - In this test the metric view alone made Genie consistent and right. The ontology text added nothing measurable on top of it, and did nothing without it.
-- MAGIC - One agent, one question, four chats per setup. The domain stayed in "Draft" status and the ontology items were never certified.
-- MAGIC - The ontology also offers snippets, synonyms and certification. None were tested.
-- MAGIC - Databricks' own benchmark claim (91% against 45% and 58%) was not tested here.
