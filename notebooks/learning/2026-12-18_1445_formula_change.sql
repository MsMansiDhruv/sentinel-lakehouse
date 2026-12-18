-- Databricks notebook source
-- MAGIC %md
-- MAGIC # When a definition changes: the change
-- MAGIC **Created:** 2026-12-18 · Run after `2026-12-18_1430_formula_change_setup`.
-- MAGIC
-- MAGIC New business rule: **net revenue no longer includes tax** (tax is a pass-through). The formula becomes price x (1 - discount), returned lines left out.
-- MAGIC
-- MAGIC What I change:
-- MAGIC - `workspace.semantic_lab.finance_metrics`: the `net_revenue` measure. Feeds the Finance and Executive Genie spaces.
-- MAGIC - `workspace.semantic_drift.lineitem_net`: the `net_line_amount` column, the one shared base. Feeds `shared_finance_metrics` and `shared_regional_metrics`.
-- MAGIC
-- MAGIC What I deliberately do **not** change: `regional_revenue_metrics`, which has its own copy of the old formula (as if nobody remembered it exists). Also not touched: the glossary table.

-- COMMAND ----------

CREATE OR REPLACE VIEW workspace.semantic_lab.finance_metrics WITH METRICS LANGUAGE YAML AS $$
version: 1.1
comment: "Finance terms from the glossary, on TPC-H line items"
source: samples.tpch.lineitem
dimensions:
  - name: receipt_year
    expr: year(l_receiptdate)
    comment: "Year the customer received the goods"
  - name: ship_mode
    expr: l_shipmode
    comment: "Shipping mode"
measures:
  - name: net_revenue
    expr: SUM(l_extendedprice * (1 - l_discount)) FILTER (WHERE l_returnflag <> 'R')
    comment: "Net revenue: billed amount after discount, tax left out, returned lines left out"
  - name: gross_revenue
    expr: SUM(l_extendedprice) FILTER (WHERE l_returnflag <> 'R')
    comment: "Gross revenue: extended price before discount and tax, returned lines left out"
  - name: discount_rate
    expr: 1 - SUM(l_extendedprice * (1 - l_discount)) FILTER (WHERE l_returnflag <> 'R') / SUM(l_extendedprice) FILTER (WHERE l_returnflag <> 'R')
    comment: "Discount rate: share of list price given away, returned lines left out"
$$;

-- COMMAND ----------

CREATE OR REPLACE VIEW workspace.semantic_drift.lineitem_net AS
SELECT l_orderkey, l_returnflag, l_receiptdate,
       l_extendedprice * (1 - l_discount) AS net_line_amount
FROM samples.tpch.lineitem;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## What every metric view says now
-- MAGIC Plain-SQL truth for the new rule: all regions 165,831,184,124.80 and Europe 33,357,297,537.24 (1996). The old rule gave 172,467,039,058.65 and 34,692,542,416.58.

-- COMMAND ----------

SELECT 'finance_metrics (Finance + Executive spaces)' AS metric_view, MEASURE(net_revenue) AS net_revenue_1996
FROM workspace.semantic_lab.finance_metrics WHERE receipt_year = 1996
UNION ALL
SELECT 'shared_finance_metrics', MEASURE(net_revenue)
FROM workspace.semantic_drift.shared_finance_metrics WHERE receipt_year = 1996
UNION ALL
SELECT 'regional_revenue_metrics (copy), Europe', MEASURE(net_revenue)
FROM workspace.semantic_drift.regional_revenue_metrics WHERE receipt_year = 1996 AND region_name = 'EUROPE'
UNION ALL
SELECT 'shared_regional_metrics, Europe', MEASURE(net_revenue)
FROM workspace.semantic_drift.shared_regional_metrics WHERE receipt_year = 1996 AND region_name = 'EUROPE';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## The glossary was not touched by any of this

-- COMMAND ----------

SELECT term, formula FROM workspace.semantic_lab.glossary WHERE term = 'Net revenue';
