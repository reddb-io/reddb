---
"@reddb-io/cli": patch
---

Accept boolean COALESCE predicates in PostgreSQL queries and preserve NULL through negation. This fixes the NetBird Management query that reads proxy-targeted domain resources in its network-map snapshot.
