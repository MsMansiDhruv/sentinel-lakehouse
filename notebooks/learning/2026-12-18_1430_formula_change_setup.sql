-- Databricks notebook source
-- MAGIC %md
-- MAGIC # When a definition changes: setup (before the change)
-- MAGIC **Created:** 2026-12-18 · **Data:** `samples.tpch` · **Schema:** `workspace.semantic_drift`
-- MAGIC
-- MAGIC Two questions:
-- MAGIC 1. If I change a formula in a metric view, do all Genie spaces on it follow? (`finance_metrics` feeds the Finance and Executive spaces.)
-- MAGIC 2. If another space has its **own** metric view with a **copy** of the formula, what happens when the original changes? And does one shared base view fix it?
-- MAGIC
-- MAGIC This notebook builds three more setups, all with the **current** rule: net revenue = price x (1 - discount) x (1 + tax), returned lines left out, counted by receipt year.
-- MAGIC - **Copy:** `regional_revenue_metrics` has its own copy of the formula. A Genie space "Regional Revenue Genie" uses only this view.
-- MAGIC - **Shared:** the formula lives once in a plain view `lineitem_net` (column `net_line_amount`). Two metric views, `shared_finance_metrics` and `shared_regional_metrics`, both sum that column. Two spaces: "Shared Finance Genie" and "Shared Regional Genie".
-- MAGIC
-- MAGIC The next notebook (`formula_change`) changes the rule to **leave tax out** in `finance_metrics` and in `lineitem_net`, but not in the copy.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.semantic_drift;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Copy: a separate metric view with its own copy of the formula (joins to region)

-- COMMAND ----------

CREATE OR REPLACE VIEW workspace.semantic_drift.regional_revenue_metrics WITH METRICS LANGUAGE YAML AS $$
version: 1.1
comment: "Revenue by region. Has its own copy of the net revenue formula."
source: samples.tpch.lineitem
joins:
  - name: orders
    source: samples.tpch.orders
    on: source.l_orderkey = orders.o_orderkey
    joins:
      - name: customer
        source: samples.tpch.customer
        on: orders.o_custkey = customer.c_custkey
        joins:
          - name: nation
            source: samples.tpch.nation
            on: customer.c_nationkey = nation.n_nationkey
            joins:
              - name: region
                source: samples.tpch.region
                on: nation.n_regionkey = region.r_regionkey
dimensions:
  - name: receipt_year
    expr: year(l_receiptdate)
    comment: "Year the customer received the goods"
  - name: region_name
    expr: orders.customer.nation.region.r_name
    comment: "Region of the customer"
measures:
  - name: net_revenue
    expr: SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) FILTER (WHERE l_returnflag <> 'R')
    comment: "Net revenue: billed amount after discount and tax, returned lines left out"
$$;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Shared: the formula once in a base view, two metric views on top

-- COMMAND ----------

CREATE OR REPLACE VIEW workspace.semantic_drift.lineitem_net AS
SELECT l_orderkey, l_returnflag, l_receiptdate,
       l_extendedprice * (1 - l_discount) * (1 + l_tax) AS net_line_amount
FROM samples.tpch.lineitem;

-- COMMAND ----------

CREATE OR REPLACE VIEW workspace.semantic_drift.shared_finance_metrics WITH METRICS LANGUAGE YAML AS $$
version: 1.1
comment: "Finance view on the shared base. The net revenue formula lives in lineitem_net."
source: workspace.semantic_drift.lineitem_net
dimensions:
  - name: receipt_year
    expr: year(l_receiptdate)
    comment: "Year the customer received the goods"
measures:
  - name: net_revenue
    expr: SUM(net_line_amount) FILTER (WHERE l_returnflag <> 'R')
    comment: "Net revenue from the shared base view, returned lines left out"
$$;

-- COMMAND ----------

CREATE OR REPLACE VIEW workspace.semantic_drift.shared_regional_metrics WITH METRICS LANGUAGE YAML AS $$
version: 1.1
comment: "Regional view on the shared base. The net revenue formula lives in lineitem_net."
source: workspace.semantic_drift.lineitem_net
joins:
  - name: orders
    source: samples.tpch.orders
    on: source.l_orderkey = orders.o_orderkey
    joins:
      - name: customer
        source: samples.tpch.customer
        on: orders.o_custkey = customer.c_custkey
        joins:
          - name: nation
            source: samples.tpch.nation
            on: customer.c_nationkey = nation.n_nationkey
            joins:
              - name: region
                source: samples.tpch.region
                on: nation.n_regionkey = region.r_regionkey
dimensions:
  - name: receipt_year
    expr: year(l_receiptdate)
    comment: "Year the customer received the goods"
  - name: region_name
    expr: orders.customer.nation.region.r_name
    comment: "Region of the customer"
measures:
  - name: net_revenue
    expr: SUM(net_line_amount) FILTER (WHERE l_returnflag <> 'R')
    comment: "Net revenue from the shared base view, returned lines left out"
$$;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Truth by plain SQL, current rule (with tax) and the rule after the change (without tax)

-- COMMAND ----------

SELECT 'net revenue 1996, all regions' AS what,
  SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) FILTER (WHERE l_returnflag <> 'R') AS with_tax,
  SUM(l_extendedprice * (1 - l_discount)) FILTER (WHERE l_returnflag <> 'R') AS without_tax
FROM samples.tpch.lineitem WHERE year(l_receiptdate) = 1996
UNION ALL
SELECT 'net revenue 1996, Europe',
  SUM(l.l_extendedprice * (1 - l.l_discount) * (1 + l.l_tax)) FILTER (WHERE l.l_returnflag <> 'R'),
  SUM(l.l_extendedprice * (1 - l.l_discount)) FILTER (WHERE l.l_returnflag <> 'R')
FROM samples.tpch.lineitem l
JOIN samples.tpch.orders o ON l.l_orderkey = o.o_orderkey
JOIN samples.tpch.customer c ON o.o_custkey = c.c_custkey
JOIN samples.tpch.nation n ON c.c_nationkey = n.n_nationkey
JOIN samples.tpch.region r ON n.n_regionkey = r.r_regionkey
WHERE year(l.l_receiptdate) = 1996 AND r.r_name = 'EUROPE';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Every metric view, right now (all should show the with-tax numbers)

-- COMMAND ----------

SELECT 'finance_metrics (feeds Finance + Executive)' AS metric_view, MEASURE(net_revenue) AS net_revenue_1996
FROM workspace.semantic_lab.finance_metrics WHERE receipt_year = 1996
UNION ALL
SELECT 'regional_revenue_metrics (copy), Europe', MEASURE(net_revenue)
FROM workspace.semantic_drift.regional_revenue_metrics WHERE receipt_year = 1996 AND region_name = 'EUROPE'
UNION ALL
SELECT 'shared_finance_metrics', MEASURE(net_revenue)
FROM workspace.semantic_drift.shared_finance_metrics WHERE receipt_year = 1996
UNION ALL
SELECT 'shared_regional_metrics, Europe', MEASURE(net_revenue)
FROM workspace.semantic_drift.shared_regional_metrics WHERE receipt_year = 1996 AND region_name = 'EUROPE';
