---
"@reddb-io/cli": patch
---

`REDDB_BOOTSTRAP_MANIFEST` works with a manifest that names a preset. Before, the server stopped at the start with a stack overflow; only the option `--bootstrap-manifest` worked. `--bootstrap-cert-out` now works together with a manifest too. Before, the server said that the option was missing.
