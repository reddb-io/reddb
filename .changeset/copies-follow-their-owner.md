---
"@reddb-io/cli": patch
---

After a range of a cluster got a new owner, a copy could keep rows that only the former owner had sent, and confirm rows of the new owner without storing them. Such a copy now confirms nothing until it has received a full copy (B-1115).
