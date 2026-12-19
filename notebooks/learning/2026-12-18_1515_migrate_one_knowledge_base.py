# Databricks notebook source
# MAGIC %md
# MAGIC # One knowledge base, many environments: dev to UAT
# MAGIC **Created:** 2026-12-18 · Run after `2026-12-18_1445_formula_change`.
# MAGIC
# MAGIC Question: I have dev, UAT and prod. How do I keep **one** definition of "net revenue" and move it between them?
# MAGIC
# MAGIC What I can test on Free Edition: one workspace, so "dev" is the schema `semantic_lab` and "UAT" is a second schema `semantic_uat` in the same workspace. The moving parts are the same as across workspaces: (1) the metric view is code with the schema as a parameter, (2) the Genie space is exported as JSON and created again pointing at the new schema.
# MAGIC
# MAGIC What this notebook does **not** prove: separate workspaces, service principals, CI/CD, bundles.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 0: put dev back to the original rule (tax included)
# MAGIC The last notebook left `finance_metrics` on the no-tax rule. I restore the original so the earlier results can be reproduced, and so dev and UAT start from the same definition.

# COMMAND ----------

# The definition is code, with the target schema as the only parameter.
FINANCE_METRICS_YAML = """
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
    comment: "Net revenue: billed amount after discount, plus tax, returned lines left out"
  - name: gross_revenue
    expr: SUM(l_extendedprice) FILTER (WHERE l_returnflag <> 'R')
    comment: "Gross revenue: extended price before discount and tax, returned lines left out"
  - name: discount_rate
    expr: 1 - SUM(l_extendedprice * (1 - l_discount)) FILTER (WHERE l_returnflag <> 'R') / SUM(l_extendedprice) FILTER (WHERE l_returnflag <> 'R')
    comment: "Discount rate: share of list price given away, returned lines left out"
"""

def deploy_finance_metrics(catalog: str, schema: str):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
    spark.sql(f"CREATE OR REPLACE VIEW {catalog}.{schema}.finance_metrics WITH METRICS LANGUAGE YAML AS $$\n{FINANCE_METRICS_YAML}$$")

deploy_finance_metrics("workspace", "semantic_lab")   # restore dev
print("dev restored")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: deploy the same metric view to "UAT" (a second schema)

# COMMAND ----------

deploy_finance_metrics("workspace", "semantic_uat")
display(spark.sql("""
SELECT 'dev  (semantic_lab)' AS env, MEASURE(net_revenue) AS net_revenue_1996 FROM workspace.semantic_lab.finance_metrics WHERE receipt_year = 1996
UNION ALL
SELECT 'uat  (semantic_uat)', MEASURE(net_revenue) FROM workspace.semantic_uat.finance_metrics WHERE receipt_year = 1996
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: export the Finance Genie space as JSON
# MAGIC Genie Management REST API: `GET /api/2.0/genie/spaces/{id}?include_serialized_space=true`. The notebook's own token is used; no secret is typed anywhere.

# COMMAND ----------

import json, requests

ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
HOST = "https://" + spark.conf.get("spark.databricks.workspaceUrl")
TOKEN = ctx.apiToken().get()
H = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}

DEV_SPACE_ID = "01f1faab8bb918dcbc7b88d00a4820ea"   # Finance Genie (dev)
r = requests.get(f"{HOST}/api/2.0/genie/spaces/{DEV_SPACE_ID}", params={"include_serialized_space": "true"}, headers=H)
print("status", r.status_code)
space = r.json() if r.ok else {}
if not r.ok:
    print(r.text[:1500])
else:
    print({k: v for k, v in space.items() if k != "serialized_space"})
    ser = space["serialized_space"]
    ser_text = ser if isinstance(ser, str) else json.dumps(ser)
    print("serialized_space characters:", len(ser_text))
    print(json.dumps(json.loads(ser_text), indent=1)[:2500])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: point the copy at the UAT schema and create it
# MAGIC The only edit is the schema name inside the JSON. Title and warehouse are set at creation.

# COMMAND ----------

new_text = ser_text.replace("workspace.semantic_lab", "workspace.semantic_uat")
print("schema references replaced:", ser_text.count("workspace.semantic_lab"))

body = {
    "title": "Finance Genie (UAT)",
    "description": "Clone of Finance Genie, pointed at workspace.semantic_uat",
    "warehouse_id": space.get("warehouse_id"),
    "serialized_space": new_text,
}
if not body["warehouse_id"]:
    wh = requests.get(f"{HOST}/api/2.0/sql/warehouses", headers=H).json()["warehouses"]
    body["warehouse_id"] = wh[0]["id"]
print("warehouse", body["warehouse_id"])

# create it in the same folder as the source if the API told us where that is
if space.get("parent_path"):
    body["parent_path"] = space["parent_path"]

r2 = requests.post(f"{HOST}/api/2.0/genie/spaces", headers=H, data=json.dumps(body))
print("status", r2.status_code)
print(r2.text[:1500])
UAT_SPACE_ID = r2.json().get("space_id") if r2.ok else None
if UAT_SPACE_ID:
    print("open it:", f"{HOST}/genie/rooms/{UAT_SPACE_ID}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: check what the copy points at

# COMMAND ----------

if UAT_SPACE_ID:
    r3 = requests.get(f"{HOST}/api/2.0/genie/spaces/{UAT_SPACE_ID}", params={"include_serialized_space": "true"}, headers=H)
    copy_text = r3.json()["serialized_space"]
    copy_text = copy_text if isinstance(copy_text, str) else json.dumps(copy_text)
    print("tables in the copy still pointing at semantic_lab:", copy_text.count("semantic_lab"))
    print("tables in the copy pointing at semantic_uat:     ", copy_text.count("semantic_uat"))
