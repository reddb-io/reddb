---
"@reddb-io/cli": patch
---

Speed up disposable PGO Pass-1 instrumentation builds in `release.yml` by compiling Pass 1 with `lto=false`, `codegen-units=16`, and `opt-level=2` while keeping Pass 2 `--profile release-pgo` (`opt-level=3`, `lto="fat"`, `codegen-units=1`) untouched.
