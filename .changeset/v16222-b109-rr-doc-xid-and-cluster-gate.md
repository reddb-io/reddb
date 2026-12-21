---
"@reddb-io/cli": patch
---

Allocate a proper commit-boundary MVCC XID (`xmin > 0`) for autocommit `DOCUMENT` inserts (preserving legacy `xmin = 0` entity readability) so concurrent `REPEATABLE READ` snapshots stay isolated, and fail closed pre-execution on distributed cluster `REPEATABLE READ` / `SERIALIZABLE` reads across remote/sharded owners instead of silently downgrading to fresh peer snapshots.
