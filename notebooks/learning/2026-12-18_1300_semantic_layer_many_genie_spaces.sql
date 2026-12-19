-- Databricks notebook source
-- MAGIC %md
-- MAGIC # One set of definitions, many Genie spaces
-- MAGIC **Created:** 2026-12-18 · **Data:** `samples.tpch` (lineitem, orders, customer, nation, region) · **Schema:** `workspace.semantic_lab`
-- MAGIC
-- MAGIC The question: if every business term is defined once, with its exact formula, do separate Genie spaces built on those definitions give the same answers, and are the answers right?
-- MAGIC
-- MAGIC **The framework has three layers:**
-- MAGIC 1. A **glossary** table: each term, its plain-words definition, its formula, and which date it is counted by.
-- MAGIC 2. Three **metric views**, one per business area (finance, logistics, sales). Each formula in the glossary is written once, exactly, in YAML.
-- MAGIC 3. **Genie spaces** built on those metric views, plus one control space on the raw tables only.
-- MAGIC
-- MAGIC **Checking:** a `truth` table is computed with plain SQL from the glossary formulas, with no metric view involved. Every Genie answer is compared with it.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. The glossary: terms and formulas in one place

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.semantic_lab;

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.semantic_lab.glossary AS
SELECT * FROM VALUES
  ('Net revenue',          'finance',   'Billed amount after discount and tax. Returned lines are left out.',                         'SUM(extended price x (1 - discount) x (1 + tax)) over lines not returned',                 'year the customer received the goods'),
  ('Gross revenue',        'finance',   'Extended price before discount and tax. Returned lines are left out.',                       'SUM(extended price) over lines not returned',                                              'year the customer received the goods'),
  ('Discount rate',        'finance',   'Share of the list price given away. Returned lines are left out.',                           '1 - SUM(extended price x (1 - discount)) / SUM(extended price) over lines not returned',   'year the customer received the goods'),
  ('Late delivery rate',   'logistics', 'Share of lines received after the commit date.',                                             'lines with receipt date > commit date / all lines',                                        'year the customer received the goods'),
  ('Average days late',    'logistics', 'Average delay, counting only the lines that were late.',                                     'AVG(receipt date - commit date) over late lines only',                                     'year the customer received the goods'),
  ('Return rate',          'logistics', 'Share of lines that were returned.',                                                         'lines with return flag R / all lines',                                                     'year the customer received the goods'),
  ('Order count',          'sales',     'Number of orders placed.',                                                                   'COUNT(orders)',                                                                            'year the order was placed'),
  ('Active customers',     'sales',     'Customers with at least one order in the year.',                                             'COUNT(DISTINCT customer) over orders',                                                     'year the order was placed'),
  ('Average order value',  'sales',     'Average total price of an order.',                                                           'AVG(order total price)',                                                                   'year the order was placed')
AS t(term, area, definition, formula, counted_by_date);

-- COMMAND ----------

SELECT * FROM workspace.semantic_lab.glossary ORDER BY area, term;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Metric views: each formula written once, exactly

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
    expr: SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) FILTER (WHERE l_returnflag <> 'R')
    comment: "Net revenue: billed amount after discount and tax, returned lines left out"
  - name: gross_revenue
    expr: SUM(l_extendedprice) FILTER (WHERE l_returnflag <> 'R')
    comment: "Gross revenue: extended price before discount and tax, returned lines left out"
  - name: discount_rate
    expr: 1 - SUM(l_extendedprice * (1 - l_discount)) FILTER (WHERE l_returnflag <> 'R') / SUM(l_extendedprice) FILTER (WHERE l_returnflag <> 'R')
    comment: "Discount rate: share of list price given away, returned lines left out"
$$;

-- COMMAND ----------

CREATE OR REPLACE VIEW workspace.semantic_lab.logistics_metrics WITH METRICS LANGUAGE YAML AS $$
version: 1.1
comment: "Logistics terms from the glossary, on TPC-H line items"
source: samples.tpch.lineitem
dimensions:
  - name: receipt_year
    expr: year(l_receiptdate)
    comment: "Year the customer received the goods"
  - name: ship_mode
    expr: l_shipmode
    comment: "Shipping mode"
measures:
  - name: late_delivery_rate
    expr: COUNT(1) FILTER (WHERE l_receiptdate > l_commitdate) / COUNT(1)
    comment: "Late delivery rate: share of lines received after the commit date"
  - name: avg_days_late
    expr: AVG(datediff(l_receiptdate, l_commitdate)) FILTER (WHERE l_receiptdate > l_commitdate)
    comment: "Average days late: average delay counting only late lines"
  - name: return_rate
    expr: COUNT(1) FILTER (WHERE l_returnflag = 'R') / COUNT(1)
    comment: "Return rate: share of lines that were returned"
$$;

-- COMMAND ----------

CREATE OR REPLACE VIEW workspace.semantic_lab.sales_metrics WITH METRICS LANGUAGE YAML AS $$
version: 1.1
comment: "Sales terms from the glossary, on TPC-H orders with customer, nation and region"
source: samples.tpch.orders
joins:
  - name: customer
    source: samples.tpch.customer
    on: source.o_custkey = customer.c_custkey
    joins:
      - name: nation
        source: samples.tpch.nation
        on: customer.c_nationkey = nation.n_nationkey
        joins:
          - name: region
            source: samples.tpch.region
            on: nation.n_regionkey = region.r_regionkey
dimensions:
  - name: order_year
    expr: year(o_orderdate)
    comment: "Year the order was placed"
  - name: market_segment
    expr: customer.c_mktsegment
    comment: "Customer market segment"
  - name: nation_name
    expr: customer.nation.n_name
    comment: "Nation of the customer"
  - name: region_name
    expr: customer.nation.region.r_name
    comment: "Region of the customer"
measures:
  - name: order_count
    expr: COUNT(1)
    comment: "Order count: number of orders placed"
  - name: active_customers
    expr: COUNT(DISTINCT o_custkey)
    comment: "Active customers: customers with at least one order in the year"
  - name: avg_order_value
    expr: AVG(o_totalprice)
    comment: "Average order value: average total price of an order"
$$;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. The truth table: the same formulas in plain SQL, no metric view

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.semantic_lab.truth AS
WITH li AS (
  SELECT year(l_receiptdate) AS yr,
    SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) FILTER (WHERE l_returnflag <> 'R') AS net_revenue,
    SUM(l_extendedprice) FILTER (WHERE l_returnflag <> 'R') AS gross_revenue,
    1 - SUM(l_extendedprice * (1 - l_discount)) FILTER (WHERE l_returnflag <> 'R') / SUM(l_extendedprice) FILTER (WHERE l_returnflag <> 'R') AS discount_rate,
    COUNT(*) FILTER (WHERE l_receiptdate > l_commitdate) / COUNT(*) AS late_delivery_rate,
    AVG(datediff(l_receiptdate, l_commitdate)) FILTER (WHERE l_receiptdate > l_commitdate) AS avg_days_late,
    COUNT(*) FILTER (WHERE l_returnflag = 'R') / COUNT(*) AS return_rate
  FROM samples.tpch.lineitem GROUP BY 1
), o AS (
  SELECT year(o_orderdate) AS yr, COUNT(*) AS order_count, COUNT(DISTINCT o_custkey) AS active_customers, AVG(o_totalprice) AS avg_order_value
  FROM samples.tpch.orders GROUP BY 1
)
SELECT yr AS year, term, CAST(value AS DOUBLE) AS value FROM (
  SELECT yr, stack(6,
    'Net revenue', CAST(net_revenue AS DOUBLE), 'Gross revenue', CAST(gross_revenue AS DOUBLE), 'Discount rate', CAST(discount_rate AS DOUBLE),
    'Late delivery rate', CAST(late_delivery_rate AS DOUBLE), 'Average days late', CAST(avg_days_late AS DOUBLE), 'Return rate', CAST(return_rate AS DOUBLE)) AS (term, value)
  FROM li)
UNION ALL
SELECT yr, term, CAST(value AS DOUBLE) FROM (
  SELECT yr, stack(3, 'Order count', CAST(order_count AS DOUBLE), 'Active customers', CAST(active_customers AS DOUBLE), 'Average order value', CAST(avg_order_value AS DOUBLE)) AS (term, value)
  FROM o);

-- COMMAND ----------

SELECT term, year, value FROM workspace.semantic_lab.truth WHERE year IN (1996, 1997) ORDER BY term, year;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Check: metric views against the truth table (1996 and 1997)
-- MAGIC `diff` should be zero for every row, apart from floating-point noise.

-- COMMAND ----------

WITH mv AS (
  SELECT 'Net revenue' AS term, receipt_year AS year, MEASURE(net_revenue) AS value FROM workspace.semantic_lab.finance_metrics WHERE receipt_year IN (1996, 1997) GROUP BY ALL
  UNION ALL SELECT 'Gross revenue', receipt_year, MEASURE(gross_revenue) FROM workspace.semantic_lab.finance_metrics WHERE receipt_year IN (1996, 1997) GROUP BY ALL
  UNION ALL SELECT 'Discount rate', receipt_year, MEASURE(discount_rate) FROM workspace.semantic_lab.finance_metrics WHERE receipt_year IN (1996, 1997) GROUP BY ALL
  UNION ALL SELECT 'Late delivery rate', receipt_year, MEASURE(late_delivery_rate) FROM workspace.semantic_lab.logistics_metrics WHERE receipt_year IN (1996, 1997) GROUP BY ALL
  UNION ALL SELECT 'Average days late', receipt_year, MEASURE(avg_days_late) FROM workspace.semantic_lab.logistics_metrics WHERE receipt_year IN (1996, 1997) GROUP BY ALL
  UNION ALL SELECT 'Return rate', receipt_year, MEASURE(return_rate) FROM workspace.semantic_lab.logistics_metrics WHERE receipt_year IN (1996, 1997) GROUP BY ALL
  UNION ALL SELECT 'Order count', order_year, MEASURE(order_count) FROM workspace.semantic_lab.sales_metrics WHERE order_year IN (1996, 1997) GROUP BY ALL
  UNION ALL SELECT 'Active customers', order_year, MEASURE(active_customers) FROM workspace.semantic_lab.sales_metrics WHERE order_year IN (1996, 1997) GROUP BY ALL
  UNION ALL SELECT 'Average order value', order_year, MEASURE(avg_order_value) FROM workspace.semantic_lab.sales_metrics WHERE order_year IN (1996, 1997) GROUP BY ALL
)
SELECT t.term, t.year, t.value AS truth, mv.value AS metric_view, mv.value - t.value AS diff
FROM workspace.semantic_lab.truth t JOIN mv ON t.term = mv.term AND t.year = mv.year
ORDER BY t.term, t.year;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Orders from the Europe region in 1996 (the join test)
-- MAGIC Truth by plain SQL with four tables joined by hand, then through the metric view.

-- COMMAND ----------

SELECT 'plain SQL, four tables joined' AS source, COUNT(*) AS orders
FROM samples.tpch.orders o
JOIN samples.tpch.customer c ON o.o_custkey = c.c_custkey
JOIN samples.tpch.nation n ON c.c_nationkey = n.n_nationkey
JOIN samples.tpch.region r ON n.n_regionkey = r.r_regionkey
WHERE r.r_name = 'EUROPE' AND year(o.o_orderdate) = 1996
UNION ALL
SELECT 'metric view', MEASURE(order_count)
FROM workspace.semantic_lab.sales_metrics WHERE order_year = 1996 AND region_name = 'EUROPE';


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Return rate in 1994 (returns exist only before mid-1995 in TPC-H)

-- COMMAND ----------

SELECT 'plain SQL' AS source,
  COUNT(*) FILTER (WHERE l_returnflag = 'R') / COUNT(*) AS return_rate
FROM samples.tpch.lineitem WHERE year(l_receiptdate) = 1994
UNION ALL
SELECT 'metric view', MEASURE(return_rate)
FROM workspace.semantic_lab.logistics_metrics WHERE receipt_year = 1994;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. What the Genie spaces answered (asked by hand in fresh chats, 18 Dec 2026)
-- MAGIC Five Genie agents: Finance, Logistics, Sales and Executive sit on the metric views; Raw Tables Genie has only the raw tables.
-- MAGIC
-- MAGIC | Space | Question | Genie said | Truth | Match |
-- MAGIC |---|---|---|---|---|
-- MAGIC | Finance | Net revenue 1996 | $172.47 billion | 172,467,039,058.65 | yes |
-- MAGIC | Finance | Gross revenue 1996 | 174,561,485,160.20 | 174,561,485,160.20 | yes |
-- MAGIC | Finance | Discount rate 1996 | 0.050013 | 0.050013 | yes |
-- MAGIC | Finance | Net revenue 1994 | $86.0 billion | 86,006,592,033.33 | yes |
-- MAGIC | Logistics | Late delivery rate 1996 | 63.2% | 63.22% | yes |
-- MAGIC | Logistics | Average days late 1996 | 41.23 | 41.2335 | yes |
-- MAGIC | Logistics | Return rate 1994 | 50.0% | 50.00% | yes |
-- MAGIC | Sales | Orders 1996 | 1,141,556 | 1,141,556 | yes |
-- MAGIC | Sales | Active customers 1996 | 433,554 | 433,554 | yes |
-- MAGIC | Sales | Average order value 1996 | 151,202.03 | 151,202.03 | yes |
-- MAGIC | Sales | Orders from Europe 1996 | 228,744 | 228,744 | yes |
-- MAGIC | Executive | Net revenue 1996 | $172.47 billion | 172,467,039,058.65 | yes |
-- MAGIC | Executive | Late delivery rate 1996 | 63.2% | 63.22% | yes |
-- MAGIC | Executive | Average order value 1996 | 151,202.03 | 151,202.03 | yes |
-- MAGIC | Raw Tables | Net revenue 1996 | 165,967,723,990.46 | 172,467,039,058.65 | no (3.8% low) |
-- MAGIC | Raw Tables | Late delivery rate 1996 | 63.22% | 63.22% | yes |
-- MAGIC | Raw Tables | Return rate 1994 | 50.01% | 50.00% | no (slightly off) |
-- MAGIC
-- MAGIC Metric-view spaces: 14 of 14. Raw tables: 1 of 3. The raw space left out tax and the returned-lines rule and used the order date. Each question was asked once; Genie rounds some values on screen.
