---
"@reddb-io/cli": patch
---

CSV foreign tables only read files below the `base_path` of their server. `base_path` is now required, `path` must be relative and cannot contain `..`, and only a platform administrator can create or drop a foreign server (B-204).
