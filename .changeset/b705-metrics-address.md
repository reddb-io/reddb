---
"@reddb-io/cli": patch
---

The metrics address (`RED_METRICS_BIND`) serves only `/metrics`, `/health/*` and `/ready/*`. It also served `/api/v1/query`, `/api/v1/query_range` and `/api/v1/write`, so on a server without a required login anyone who reached it could store samples. These routes stay on the main address.

With `RED_ADMIN_TOKEN` set and policies in use, `/metrics`, `/admin/status` and `/admin/audit` accept that token again. Before, they answered `401` to everybody.
