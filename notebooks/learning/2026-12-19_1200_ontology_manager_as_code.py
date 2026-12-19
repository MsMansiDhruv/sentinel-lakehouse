# Databricks notebook source
# MAGIC %md
# MAGIC # Ontology Manager as code: what can I script, and what only lives in the UI?
# MAGIC **Created:** 2026-12-19 · Run after `2026-12-18_1515_migrate_one_knowledge_base`.
# MAGIC
# MAGIC In the UI I built one domain ("Orders and Revenue") by hand: a governed tag, a published Page, a metric view and a Genie agent attached, and a certification.
# MAGIC
# MAGIC Question: can I do the same **from code**, so dev, UAT and prod can share one knowledge base?
# MAGIC
# MAGIC Every call below is real, made with this notebook's own token against this workspace. Each cell prints the HTTP status and the reply, including failures. Nothing is simulated.
# MAGIC
# MAGIC What I cannot test here: `databricks bundle deploy` (no CLI and no token outside this workspace), Terraform, and a second workspace.

# COMMAND ----------

import json, requests

HOST = "https://" + spark.conf.get("spark.databricks.workspaceUrl")
TOKEN = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
H = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}

def call(method, path, body=None, params=None):
    r = requests.request(method, HOST + path, headers=H, params=params, data=json.dumps(body) if body is not None else None)
    try:
        out = r.json()
    except Exception:
        out = r.text[:500]
    print(f"{method} {path}  ->  {r.status_code}")
    return r.status_code, out

# the domain I made by hand in the UI (its id is in the URL of the Ontology tab)
UI_DOMAIN_ID = "2de5ed41-d91e-45be-9f44-70d9db609e3c"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Domains API: can I read the domain I made in the UI?

# COMMAND ----------

code, out = call("GET", "/api/2.0/domains")
print(json.dumps(out, indent=2)[:3000])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1b. Reset: remove what an earlier run of this notebook created
# MAGIC The objects below are created with fixed ids, so a second run would collide with the first. This makes the notebook safe to run again. It only touches the `orders-*` API objects, never the domain I made by hand.

# COMMAND ----------

from urllib.parse import quote

API_DOMAIN_ID = "orders-revenue-api"
SUB_DOMAIN_ID = "orders-late-shipments-api"
API_TAG = "orders_revenue_api"
SUB_TAG = "orders_revenue_api/late_shipments"   # a subdomain tag key must look like <parent tag>/<name>

def reset_api_objects():
    _, out = call("GET", "/api/2.0/knowledge/pages")
    for pg in (out.get("pages", []) if isinstance(out, dict) else []):
        if pg.get("domain", "").startswith("domains/orders-"):
            call("DELETE", f"/api/2.0/knowledge/{pg['name']}")
    for d in [SUB_DOMAIN_ID, API_DOMAIN_ID]:
        call("DELETE", f"/api/2.0/domains/{d}", params={"force": "true"})
    for tag in [SUB_TAG, API_TAG]:
        call("DELETE", f"/api/2.1/tag-policies/{quote(tag, safe='')}")

reset_api_objects()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create a domain from code, then a subdomain under it
# MAGIC A domain is bound to a **governed tag**. The UI creates that tag for you when you pick "New tag". From code the governed tag (a tag policy) has to exist first: my first attempt without it failed with "Tag policy ... not found". So step 2a creates it.

# COMMAND ----------

# 2a. the governed tag (a tag policy) the domain will bind to
code, out = call("POST", "/api/2.1/tag-policies", body={"tag_key": API_TAG, "description": "Governed tag for a domain created from code"})
print("   ", json.dumps(out)[:300])

# COMMAND ----------

# domain ids must be RFC-1034 (lowercase letters, digits, hyphens); the tag key can still use underscores
code, out = call("POST", "/api/2.0/domains", params={"domain_id": API_DOMAIN_ID}, body={
    "tag_key": API_TAG,
    "subtitle": "Created from a notebook with the Domains API",
    "description": "Same shape as the UI domain, but made from code.",
})
print(json.dumps(out, indent=2)[:1500])

# COMMAND ----------

def create_subdomain():
    return call("POST", "/api/2.0/domains", params={"domain_id": SUB_DOMAIN_ID}, body={
        "tag_key": SUB_TAG,
        "subtitle": "Subdomain created from code",
        "description": "A child of the API domain.",
        "parent_domain_id": API_DOMAIN_ID,
    })

code, out = create_subdomain()
print(json.dumps(out, indent=2)[:800])
if code == 404:   # its governed tag does not exist yet: create it, then try again
    code2, out2 = call("POST", "/api/2.1/tag-policies", body={"tag_key": SUB_TAG, "description": "Governed tag for a subdomain created from code"})
    print("   ", json.dumps(out2)[:300])
    code, out = create_subdomain()
    print(json.dumps(out, indent=2)[:800])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Pages API: create a draft Page, then publish it

# COMMAND ----------

PAGE_BODY = """## Definition
Late shipment = a line item received after its commit date (receipt date later than commit date).

## Business use
Logistics tracks the share of late lines per ship mode every week.
"""
code, out = call("POST", "/api/2.0/knowledge/pages", body={
    "domain": f"domains/{API_DOMAIN_ID}",
    "display_name": "Late shipment (from API)",
    "description": "Created from a notebook with the Pages API.",
    "body": PAGE_BODY,
    "synonyms": ["late delivery", "delayed shipment"],
    "state": "DRAFT",
})
print(json.dumps(out, indent=2)[:1500])
PAGE_NAME = out.get("name") if isinstance(out, dict) else None
print("PAGE_NAME =", PAGE_NAME)

# COMMAND ----------

if PAGE_NAME:
    code, out = call("PATCH", f"/api/2.0/knowledge/{PAGE_NAME}", params={"update_mask": "state"}, body={"state": "PUBLISHED"})
    print(json.dumps(out, indent=2)[:1500])

# COMMAND ----------

code, out = call("GET", "/api/2.0/knowledge/pages")
pages = out.get("pages", []) if isinstance(out, dict) else []
for p in pages:
    print(p.get("name"), "|", p.get("display_name"), "|", p.get("state"), "|", p.get("domain"))
if not pages:
    print(json.dumps(out, indent=2)[:1500])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Metric view as code: the same definition, deployed with the schema as a parameter
# MAGIC This is the pattern a bundle job would run in each environment.

# COMMAND ----------

rows = spark.sql("SHOW CREATE TABLE workspace.semantic_lab.finance_metrics").collect()
ddl = rows[0][0]
print(ddl[:1800])

# COMMAND ----------

def deploy_metric_view_from_ddl(ddl_text: str, src: str, target_catalog: str, target_schema: str):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_catalog}.{target_schema}")
    new_ddl = ddl_text.replace(src, f"{target_catalog}.{target_schema}.finance_metrics")
    spark.sql(new_ddl)

try:
    deploy_metric_view_from_ddl(ddl, "workspace.semantic_lab.finance_metrics", "workspace", "ontology_as_code")
    display(spark.sql("SELECT MEASURE(net_revenue) AS net_revenue FROM workspace.ontology_as_code.finance_metrics"))
    display(spark.sql("SELECT MEASURE(net_revenue) AS net_revenue FROM workspace.semantic_lab.finance_metrics"))
except Exception as e:
    print("deploy failed:", str(e)[:800])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Certification and domain membership are Unity Catalog tags: can SQL set them?

# COMMAND ----------

def try_sql(stmt):
    try:
        spark.sql(stmt)
        print("OK    ", stmt)
        return True
    except Exception as e:
        print("FAILED", stmt, "\n      ", str(e)[:400].replace("\n", " "))
        return False

# what did the UI write when I attached the metric view to the domain?
display(spark.sql("""
SELECT schema_name, table_name, tag_name, tag_value
FROM workspace.information_schema.table_tags
WHERE tag_name IN ('orders_revenue', 'system.certification_status')
"""))

# COMMAND ----------

# certify the metric view with SQL (the docs show TABLE; a metric view may need VIEW)
ok = try_sql("SET TAG ON TABLE workspace.semantic_lab.finance_metrics `system.certification_status` = `certified`")
if not ok:
    try_sql("SET TAG ON VIEW workspace.semantic_lab.finance_metrics `system.certification_status` = `certified`")

# put a second metric view into the UI domain by tag, no clicking
try_sql("SET TAG ON TABLE workspace.ontology_lab.lineitem_metrics `orders_revenue`")

# COMMAND ----------

display(spark.sql("""
SELECT schema_name, table_name, tag_name, tag_value
FROM workspace.information_schema.table_tags
WHERE tag_name IN ('orders_revenue', 'system.certification_status')
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Genie agent as code: export it, so a bundle can create it again
# MAGIC The bundle resource `genie_spaces` takes this JSON (inline or via `file_path`). I export the Finance agent and look at what is inside.

# COMMAND ----------

FINANCE_SPACE_ID = "01f1faab8bb918dcbc7b88d00a4820ea"
code, out = call("GET", f"/api/2.0/genie/spaces/{FINANCE_SPACE_ID}", params={"include_serialized_space": "true"})
if isinstance(out, dict):
    print({k: (v if k != "serialized_space" else f"<{len(v)} characters>") for k, v in out.items()})
    ser = json.loads(out["serialized_space"]) if out.get("serialized_space") else {}
    print("keys inside serialized_space:", list(ser.keys()))
    print("mentions domain / tag / page:", any(w in out.get("serialized_space", "").lower() for w in ["domain", "orders_revenue", "page"]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Is the domain tag on the Genie agent visible through the tags API?

# COMMAND ----------

for etype in ["genie_spaces", "genie_agents"]:
    code, out = call("GET", f"/api/2.1/unity-catalog/entity-tag-assignments/{etype}/{FINANCE_SPACE_ID}/tags")
    print(json.dumps(out, indent=2)[:600])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cleanup (run only when done looking)
# MAGIC Removes the objects this notebook created. The domain made by hand in the UI stays.

# COMMAND ----------

CLEANUP = False
if CLEANUP:
    reset_api_objects()
    try_sql("DROP VIEW IF EXISTS workspace.ontology_as_code.finance_metrics")
    try_sql("DROP SCHEMA IF EXISTS workspace.ontology_as_code")
    try_sql("UNSET TAG ON TABLE workspace.ontology_lab.lineitem_metrics `orders_revenue`")
else:
    print("CLEANUP is False: nothing removed")
