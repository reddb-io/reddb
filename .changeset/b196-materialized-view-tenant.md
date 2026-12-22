---
"@reddb-io/cli": patch
---

While authentication is enabled, a materialized view created by a user of a tenant can only be used by that tenant and by platform administrators. After an upgrade, users of a tenant cannot use a materialized view without a recorded owner until a platform administrator recreates it with `CREATE OR REPLACE MATERIALIZED VIEW`. Replacing a materialized view with another definition or owner empties it until its next refresh (B-196).
