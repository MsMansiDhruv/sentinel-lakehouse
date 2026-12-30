# Databricks notebook source
# MAGIC %md
# MAGIC # apply_ontology: one knowledge base, applied the same way in every environment
# MAGIC
# MAGIC There is no bundle resource for domains, Pages or metric views, so this notebook is the glue. A bundle job runs it on each deploy.
# MAGIC It is **idempotent**: run it twice and the second run changes nothing.
# MAGIC
# MAGIC What it applies, in order:
# MAGIC 1. a governed tag (tag policy), because a domain is bound to one
# MAGIC 2. the domain
# MAGIC 3. Pages (create if missing, update if the text changed, publish)
# MAGIC 4. the metric view, from DDL, with the schema as a parameter
# MAGIC 5. domain membership and certification, as Unity Catalog tags (plain SQL)
# MAGIC
# MAGIC Not covered, because the API does not expose it: the domain's display name and which Genie agent is attached to the domain.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "ontology_code")
dbutils.widgets.dropdown("cleanup", "false", ["false", "true"])
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
CLEANUP = dbutils.widgets.get("cleanup") == "true"

# COMMAND ----------

import json, requests
from urllib.parse import quote

HOST = "https://" + spark.conf.get("spark.databricks.workspaceUrl")
TOKEN = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
H = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}

def call(method, path, body=None, params=None, ok=(200,)):
    r = requests.request(method, HOST + path, headers=H, params=params,
                         data=json.dumps(body) if body is not None else None)
    try:
        out = r.json()
    except Exception:
        out = r.text[:300]
    print(f"{method:6} {path[:70]:70} -> {r.status_code}")
    return r.status_code, out

# COMMAND ----------

# MAGIC %md
# MAGIC ## The knowledge base, as data
# MAGIC This block is the only thing that differs between a demo and a real project. It would normally live in YAML or markdown files in git; it is inline here so the notebook runs on its own.

# COMMAND ----------

DOMAIN_ID = "orders-revenue-code"       # RFC-1034: lowercase letters, digits, hyphens
TAG_KEY = "orders_revenue_code"         # the governed tag the domain is bound to

DOMAIN = {
    "tag_key": TAG_KEY,
    "subtitle": "Orders and revenue (applied from code)",
    "description": "Net revenue, discount rate and late shipments. Applied by the apply_ontology notebook.",
    "icon": {"name": "BANK", "color": "#2E7D32"},
}

PAGES = [
    {
        "display_name": "Net revenue (from code)",
        "description": "Billed amount after discount, plus tax, returned lines left out.",
        "synonyms": ["revenue", "sales"],
        "body": (
            "## Definition\n"
            "Net revenue is the billed amount after discount, plus tax. Returned lines are left out.\n\n"
            "## Business use\n"
            "Used in the monthly finance review. Tax is included, so it is not comparable to a pre-tax number.\n"
        ),
    },
]

# metric view DDL is read from an existing metric view, so the definition has one owner
SOURCE_METRIC_VIEW = "workspace.semantic_lab.finance_metrics"
TARGET_METRIC_VIEW = f"{CATALOG}.{SCHEMA}.finance_metrics"
CERTIFY = True

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Governed tag
# MAGIC Make it first. Creating a domain without it fails with 404 "Tag policy not found".

# COMMAND ----------

def ensure_tag_policy(key, description):
    code, out = call("POST", "/api/2.1/tag-policies", {"tag_key": key, "description": description})
    if code == 200:
        print("   created tag policy", key)
    else:
        print("   not created (probably exists):", str(out)[:200])
    return code

ensure_tag_policy(TAG_KEY, "Domain tag for Orders and Revenue (applied from code)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Domain

# COMMAND ----------

code, out = call("GET", f"/api/2.0/domains/{DOMAIN_ID}")
if code != 200:
    code, out = call("POST", "/api/2.0/domains", DOMAIN, params={"domain_id": DOMAIN_ID})
    print("   created" if code == 200 else json.dumps(out)[:400])
else:
    diff = [k for k in ("subtitle", "description", "icon") if out.get(k) != DOMAIN[k]]
    if diff:
        print("   differs on", diff, "| stored:", {k: out.get(k) for k in diff})
        code, out = call("PATCH", f"/api/2.0/domains/{DOMAIN_ID}", {k: DOMAIN[k] for k in diff},
                         params={"update_mask": ",".join(diff)})
        print("   updated" if code == 200 else json.dumps(out)[:400])
    else:
        print("   domain unchanged")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Pages: create or update, then publish
# MAGIC A Page is matched by its display name inside the domain. Same name, same domain: update in place. The API refuses a second published Page with the same display name (`ALREADY_EXISTS`), so matching by name is not optional.

# COMMAND ----------

def existing_pages():
    code, out = call("GET", "/api/2.0/knowledge/pages")
    pages = out.get("pages", []) if isinstance(out, dict) else []
    return {p["display_name"]: p for p in pages if p.get("domain") == f"domains/{DOMAIN_ID}"}

def differs(name, want):
    """Read the stored Page (the list call may not return the body) and say which fields differ."""
    code, full = call("GET", f"/api/2.0/knowledge/{name}")
    full = full if code == 200 and isinstance(full, dict) else {}
    diff = []
    if (full.get("body") or "").strip() != want["body"].strip(): diff.append("body")
    if (full.get("description") or "") != want["description"]: diff.append("description")
    if sorted(full.get("synonyms") or []) != sorted(want["synonyms"]): diff.append("synonyms")
    return diff

have = existing_pages()
for pg in PAGES:
    cur = have.get(pg["display_name"])
    if cur is None:
        code, out = call("POST", "/api/2.0/knowledge/pages", {
            "domain": f"domains/{DOMAIN_ID}", "display_name": pg["display_name"],
            "description": pg["description"], "body": pg["body"],
            "synonyms": pg["synonyms"], "state": "DRAFT"})
        name = out.get("name") if isinstance(out, dict) else None
        print("   created", name)
    else:
        name = cur["name"]
        diff = differs(name, pg)
        if diff:
            call("PATCH", f"/api/2.0/knowledge/{name}", {"body": pg["body"], "description": pg["description"],
                                                         "synonyms": pg["synonyms"]},
                 params={"update_mask": "body,description,synonyms"})
            print("   updated", name, "because these differ:", diff)
        else:
            print("   unchanged", name)
    if name and (cur is None or cur.get("state") != "PUBLISHED"):
        call("PATCH", f"/api/2.0/knowledge/{name}", {"state": "PUBLISHED"}, params={"update_mask": "state"})
        print("   published", name)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Metric view: same definition, any catalog and schema
# MAGIC The DDL comes from `SHOW CREATE TABLE` on the source view. Only the three-level name is swapped.

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
ddl = spark.sql(f"SHOW CREATE TABLE {SOURCE_METRIC_VIEW}").first()[0]
ddl_target = ddl.replace(SOURCE_METRIC_VIEW, TARGET_METRIC_VIEW, 1)
ddl_target = ddl_target.replace("CREATE VIEW", "CREATE OR REPLACE VIEW", 1) if "CREATE OR REPLACE" not in ddl_target else ddl_target
spark.sql(ddl_target)
display(spark.sql(f"SELECT MEASURE(net_revenue) AS net_revenue FROM {TARGET_METRIC_VIEW}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Put the metric view in the domain and certify it (plain SQL)

# COMMAND ----------

spark.sql(f"SET TAG ON TABLE {TARGET_METRIC_VIEW} `{TAG_KEY}`")
if CERTIFY:
    spark.sql(f"SET TAG ON TABLE {TARGET_METRIC_VIEW} `system.certification_status` = `certified`")
display(spark.sql(f"""
  SELECT tag_name, tag_value FROM {CATALOG}.information_schema.table_tags
  WHERE schema_name = '{SCHEMA}' AND table_name = 'finance_metrics'"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cleanup (set the `cleanup` widget to true)

# COMMAND ----------

if CLEANUP:
    for pg in existing_pages().values():
        call("DELETE", f"/api/2.0/knowledge/{pg['name']}")
    call("DELETE", f"/api/2.0/domains/{DOMAIN_ID}", params={"force": "true"})
    call("DELETE", f"/api/2.1/tag-policies/{quote(TAG_KEY, safe='')}")
    spark.sql(f"DROP VIEW IF EXISTS {TARGET_METRIC_VIEW}")
    spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{SCHEMA}")
    print("cleaned up")
else:
    print("cleanup is off")
