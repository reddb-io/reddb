---
"@reddb-io/cli": patch
---

Users of a tenant can no longer change settings of the whole server or run its maintenance. Changing row policies or tenancy needs an administrator without a tenant, or an access policy that allows it. `EXPLAIN MIGRATION` needs an administrator without a tenant.
