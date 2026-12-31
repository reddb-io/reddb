---
"@reddb-io/cli": patch
---

Exclude disk-full cluster members from new range ownership and automatic rebalance, refresh peer health during leader reconciliation, and automatically shed ranges owned by disk-pressured members onto healthy caught-up hot mirrors.
