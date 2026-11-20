---
"@reddb-io/cli": minor
---

Servers without a remote backup backend now checkpoint automatically: every `REDDB_CHECKPOINT_INTERVAL_SECS` (default 900) when something changed, or early after `REDDB_CHECKPOINT_MAX_CHANGES` changes (default 100000). Set either to `0` to turn that trigger off.
