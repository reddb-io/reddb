---
"@reddb-io/cli": patch
---

While authentication is enabled, creating a materialized view requires the right to read its sources, and every refresh reads with the current rights of the user who created it. Views without a recorded owner keep their stored rows but are not refreshed until they are recreated with `CREATE OR REPLACE MATERIALIZED VIEW` (B-187).
