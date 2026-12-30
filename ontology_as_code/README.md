# Ontology Manager as code

What can be written down in git, and what cannot. Everything marked **ran** was run on a real Databricks Free Edition workspace.

| Piece | Where it lives as code | Status |
|---|---|---|
| Governed tag (tag policy) | `apply_ontology.py` step 1 (REST) or `databricks_tag_policy` (Terraform) | REST **ran**; Terraform not run |
| Domain, subdomain, icon | `apply_ontology.py` step 2 (REST), or `databricks_domain` (Terraform) | REST **ran**; Terraform not run |
| Pages (create, update, publish) | `apply_ontology.py` step 3 (REST) | **ran**, twice, second run reported "unchanged" |
| Metric view | `SHOW CREATE TABLE` DDL, schema as a parameter | **ran** |
| Domain membership, certification | Unity Catalog tags in SQL | **ran** |
| Genie agent | bundle resource `genie_agents` | YAML validated against the CLI schema; **not deployed** |
| Run it all on deploy | bundle job `apply_ontology` | YAML validated; **not deployed** |

No bundle resource exists for domains, Pages, metric views, tag policies or certification (checked in the CLI JSON schema, v1.32.0).

Files: `databricks.yml` (bundle), `apply_ontology.py` (notebook the job runs), `validate_bundle.py` (schema check), `domain.tf.example` (unrun).
