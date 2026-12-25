---
"@reddb-io/cli": patch
---

Exports, snapshots, retention, maintenance and repairs need the same right over HTTP and gRPC. Without `RED_ADMIN_TOKEN`, checking the chain of a ledger needs the right to read it, and clearing its integrity flag needs an administrator without a tenant.
