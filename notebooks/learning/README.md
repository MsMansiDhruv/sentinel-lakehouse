# Learning labs

Hands-on Databricks SQL notebooks. Start with `00_index.sql`.

## Verdict: when to use what

| Your situation | Use |
|---|---|
| The batch holds only changed rows | `MERGE` |
| The batch holds the full list for each key, loaded on a schedule | `INSERT ... REPLACE USING` |
| Full lists keep arriving, some late, inside a Lakeflow pipeline | `REPLACE USING` flow, with resent versions removed first |

`DELETE` + `INSERT` was fastest at 100M rows, but it is two transactions. A plain upsert is wrong for full lists: it keeps rows the source dropped.

## Results (16 December 2026)

Median of 3 rounds, seconds, Serverless Starter Warehouse (2X-Small), Databricks Free Edition. Synthetic data.

| Method | 1M rows, 90K batch | 100M rows, 9M batch |
|---|---|---|
| `DELETE` + `INSERT` | 3.4 | 3.7 |
| Plain upsert | not tested | 6.4 |
| `INSERT ... REPLACE USING` | 2.2 | 7.8 |
| `MERGE` with delete rule | 3.2 | 9.4 |
| `REPLACE USING` flow | 18.5 | 26.6 |

Limits: one small warehouse, three rounds, each batch touching every tenth store. The 1M run used a fixed order; the 100M run rotated the order of the batch methods. Not a general speed ranking.

## Public sample data: TPC-H order lines

`samples.tpch.lineitem`, 30M rows, same warehouse. Each batch resends the full list of lines for some orders.

One batch of about 2.25M rows, median of 3 rounds, seconds:

| Method | Seconds |
|---|---|
| `INSERT ... REPLACE USING` | 3.9 |
| `MERGE` with delete rule | 4.3 |
| `DELETE` + `INSERT` | 5.1 |
| `REPLACE USING` flow (refresh only, separate run) | 16.4 |

Flow refresh by batch size, median of 3: nothing new 11.7, 22K rows 16.6, 225K rows 16.5, 2.25M rows 16.4.

This uses TPC-H sample data. It is not a TPC benchmark and is not comparable with published TPC results.

## Notebooks

| Notebook | What it shows |
|---|---|
| `2026-12-16_1730_replace_using_flows_walkthrough` | Start here: one order, step by step |
| `2026-12-16_1635_replace_using_flows` | Example and flow benchmarks |
| `2026-12-16_1438_replace_using_tpch_lineitem` | Flow and SQL methods on TPC-H |
| `2026-12-16_1330_replace_using_vs_merge` | 1M row comparison |
| `2026-12-16_1345_replace_using_100M_rows` | 100M row comparison |
| `2026-12-16_1710_replace_using_flows_what_gets_written` | Table history against the files on disk |
| `2026-12-16_1700_replace_using_flows_file_layout` | Earlier exploration for 1710 |

## Search optimization (17 December 2026)

`2026-12-17_1122_search_optimization`: a `LIKE` search on about 120M rows, Databricks Free Edition, 2X-Small serverless SQL warehouse.

| | Seconds (median of 3) | Files read | Data read |
|---|---|---|---|
| Without search optimization | 0.99 | 32 | 899 MB |
| With it | 0.84 | 5 | 270 MB |

The index was 780.5 MiB, about two thirds of the table's size. One small table and a planted code, so not a general speed result.

`2026-12-17_1237_search_optimization_drawbacks`: a 4-character string and a common word read all 33 files (899 MB). `ILIKE` and `lower()` still used the index (6 files, 270 MB).

`2026-12-17_1307_search_optimization_inside`: all 225 matches sat in 1 file, and the indexed search opened 6 of 33. The index is hidden: describing it as a table returns `TABLE_OR_VIEW_NOT_FOUND`.

`2026-12-18_1105_ontology_late_shipment`: a Unity Ontology domain defining "late shipment" changed Genie's answer for 1996 from 2,301,814 to 2,887,558. Genie used the receipt-date rule but not the year-from-receipt-date part (true value 2,887,030). One agent, one question; no control run.

`2026-12-18_1230_metric_view_vs_ontology_net_revenue`: the follow-up. With a metric view on the agent, "net revenue in 1996" came back as $172.47B in 8 of 8 fresh chats (4 with the ontology items, 4 without). With only the table, or the table plus ontology domain and page, 7 of 7 gave the wrong $165.86B. One agent, one question.

`2026-12-18_1300_semantic_layer_many_genie_spaces`: one glossary of 9 terms turned into 3 metric views, then 5 Genie agents (Finance, Logistics, Sales, Executive, and a raw-tables control). Asked 17 questions in fresh chats and compared with plain SQL: the four metric-view spaces matched 14 of 14; the raw-tables space matched 1 of 3 (net revenue 1996 was $165.97B against $172.47B). Each question asked once.

`2026-12-18_1445_formula_change` (setup in `2026-12-18_1430_formula_change_setup`): net revenue changed to leave tax out, in `finance_metrics` and in one shared base view. Finance, Executive, Shared Finance and Shared Regional Genie all followed ($165.83B all regions, $33.36B Europe 1996). A Genie on its own copy of the formula still said $34.69B for Europe, 4.0% high, with no warning. Each question asked once in a fresh chat.

`2026-12-18_1515_migrate_one_knowledge_base`: the same metric view deployed to a second schema with the schema as a parameter; the Finance Genie space exported through the Genie REST API, schema name swapped, and recreated. The copy answered $172.47B. One workspace only: separate workspaces, service principals and bundles were not tested.
