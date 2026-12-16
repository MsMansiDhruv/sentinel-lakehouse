# Learning labs: REPLACE USING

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
