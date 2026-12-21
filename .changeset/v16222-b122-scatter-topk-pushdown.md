---
"@reddb-io/cli": patch
---

Reduce network traffic for distributed queries with ORDER BY and LIMIT. Owners and hot mirrors now send only the rows needed for the requested page when the coordinator can verify the sort order.
