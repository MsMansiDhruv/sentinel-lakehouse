"""Check databricks.yml against the real Databricks CLI JSON schema (no CLI, no workspace needed).

    curl -sLO https://raw.githubusercontent.com/databricks/cli/main/bundle/schema/jsonschema.json
    python validate_bundle.py jsonschema.json databricks.yml

This catches wrong field names and wrong types. It does NOT prove the bundle deploys.
"""
import json, sys, yaml
from jsonschema import Draft202012Validator

schema_path, bundle_path = sys.argv[1], sys.argv[2]
schema = json.load(open(schema_path))
doc = yaml.safe_load(open(bundle_path))
errors = sorted(Draft202012Validator(schema).iter_errors(doc), key=lambda e: list(e.path))
# ${var.x} placeholders are strings; the schema allows them via oneOf, so only real mismatches remain.
for e in errors:
    print("ERROR at", "/".join(map(str, e.path)) or "<root>", "->", e.message[:200])
print("valid" if not errors else f"{len(errors)} problem(s)")
sys.exit(1 if errors else 0)
