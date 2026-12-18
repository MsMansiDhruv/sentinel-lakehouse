-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Learning index
-- MAGIC One lesson = one notebook named `YYYY-MM-DD_HHMM_topic`. After each lesson, add it to the list and the table below.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Lessons
-- MAGIC | Date | Notebook | What it taught |
-- MAGIC |---|---|---|
-- MAGIC | 2026-12-16 13:30 | [REPLACE USING vs MERGE]($./2026-12-16_1330_replace_using_vs_merge) | Idempotency, declarative flows, atomic overwrite |
-- MAGIC | 2026-12-16 13:45 | [REPLACE USING at 100M rows]($./2026-12-16_1345_replace_using_100M_rows) | Upsert keeps dropped rows, timings change with size |
-- MAGIC | 2026-12-16 14:38 | [REPLACE USING on TPC-H order lines]($./2026-12-16_1438_replace_using_tpch_lineitem) | The same comparison on a public sample |
-- MAGIC | 2026-12-16 16:35 | [REPLACE USING flows: example and benchmarks]($./2026-12-16_1635_replace_using_flows) | Refresh time hardly changes with batch size |
-- MAGIC | 2026-12-16 17:00 | [History counts and file layout]($./2026-12-16_1700_replace_using_flows_file_layout) | Exploration, followed up in 17:10 |
-- MAGIC | 2026-12-16 17:10 | [What a change really writes]($./2026-12-16_1710_replace_using_flows_what_gets_written) | Check the files, not only the table history |
-- MAGIC | 2026-12-16 17:30 | [REPLACE USING flows, step by step]($./2026-12-16_1730_replace_using_flows_walkthrough) | Removed lines, late lists and resends on one order |
-- MAGIC | 2026-12-17 11:22 | [Search optimization]($./2026-12-17_1122_search_optimization) | 32 files read down to 5; time down a little |
-- MAGIC | 2026-12-17 12:37 | [Search optimization: when it does not help]($./2026-12-17_1237_search_optimization_drawbacks) | Short strings and common words read every file |
-- MAGIC | 2026-12-17 13:07 | [Search optimization: what happens inside]($./2026-12-17_1307_search_optimization_inside) | 225 matches in 1 file, 6 files opened; the index is hidden |
-- MAGIC | 2026-12-18 11:05 | [Unity Ontology: late shipment]($./2026-12-18_1105_ontology_late_shipment) | Earlier attempt: odd result, Genie used half of a written definition |
-- MAGIC | 2026-12-18 12:30 | [Metric view or ontology text?]($./2026-12-18_1230_metric_view_vs_ontology_net_revenue) | Net revenue: the metric view made Genie right 8 of 8 times; ontology text alone 0 of 4 |
-- MAGIC | 2026-12-18 13:00 | [One glossary, five Genie spaces]($./2026-12-18_1300_semantic_layer_many_genie_spaces) | Glossary and 3 metric views; 4 spaces on them matched SQL 14 of 14, raw-tables space 1 of 3 |
-- MAGIC | 2026-12-18 14:45 | [When a definition changes]($./2026-12-18_1445_formula_change) | Dropped tax from net revenue in one place: 4 of 5 Genie spaces followed; the one with its own copy of the formula stayed 4.0% high, with no warning. Setup: `2026-12-18_1430_formula_change_setup`. |
-- MAGIC | 2026-12-18 15:15 | [One knowledge base, dev to UAT]($./2026-12-18_1515_migrate_one_knowledge_base) | Same metric view deployed to a second schema; Finance space exported as JSON through the REST API and recreated pointing at UAT; the copy answered $172.47B. One workspace only. |
-- MAGIC
-- MAGIC ## Findings, 16 December 2026
-- MAGIC 1 million rows, 90,000-row batches, 2X-Small warehouse, median of 3 rounds.
-- MAGIC
-- MAGIC | Way | Median seconds | Rows after resending a batch (correct: 970,000) |
-- MAGIC |---|---|---|
-- MAGIC | `INSERT ... REPLACE USING` | 2.2 | 970,000 |
-- MAGIC | `MERGE` | 3.2 | 970,000 |
-- MAGIC | `DELETE` + `INSERT` | 3.4 | 970,000 |
-- MAGIC | `REPLACE USING` flow | 18.5 | **1,060,000** |
-- MAGIC
-- MAGIC - For a one-off or scheduled batch, `INSERT ... REPLACE USING` was the simplest and fastest here.
-- MAGIC - The flow earns its place with continuous pipelines and late data (`SEQUENCE BY`), not small-batch speed.
-- MAGIC - A source that can resend a version needs deduplication before the flow.
-- MAGIC
-- MAGIC This is a small test: one warehouse, three rounds, fixed order.
-- MAGIC
-- MAGIC At 100 million rows with 9 million row batches the order changed. Median seconds: DELETE plus INSERT 3.7, plain upsert 6.4, INSERT REPLACE USING 7.8, MERGE with delete 9.4, REPLACE USING flow 26.6. Plain upsert left 3 million old rows behind.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Lesson register
-- MAGIC Run the cells below. Re-running is safe: each notebook keeps exactly one row.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.learning;
CREATE TABLE IF NOT EXISTS workspace.learning.lessons (lesson_date DATE, notebook STRING, feature STRING, status STRING, finding STRING);

-- COMMAND ----------

-- To add a lesson: copy this statement and change the values
INSERT INTO workspace.learning.lessons REPLACE USING (notebook)
SELECT DATE'2026-12-16' AS lesson_date, '2026-12-16_1330_replace_using_vs_merge' AS notebook, 'REPLACE USING' AS feature, 'done' AS status,
  'Fastest batch: INSERT REPLACE USING. The flow duplicates rows when a version is resent.' AS finding;

-- COMMAND ----------

SELECT * FROM workspace.learning.lessons ORDER BY lesson_date DESC, notebook

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Next up
-- MAGIC - `system.lakeflow.pipeline_events`: rebuild a failure timeline
-- MAGIC - Genie ZeroOps: blocked, this workspace shows no Previews page
-- MAGIC - Genie Agents as subagents
-- MAGIC
-- MAGIC ## Scratch data and queries
-- MAGIC - Schemas: `workspace.replace_bench_20261216`, `workspace.replace_lab`, `workspace.replace_tpch`, `workspace.replace_flow`, `workspace.search_lab`
-- MAGIC - To remove them: `DROP SCHEMA <name> CASCADE;`
