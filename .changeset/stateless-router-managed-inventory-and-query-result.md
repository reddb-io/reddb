---
"@reddb-io/cli": patch
---

Allow `--role router` stateless cluster routers to auto-discover managed-cluster `x-reddb-inventory` via the shared supervisor secret when `REDDB_CLUSTER_INVENTORY_ID` is unset, and include standard `result.records` alongside `rows` on router `POST /query` responses.
