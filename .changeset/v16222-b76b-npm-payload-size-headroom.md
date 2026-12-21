---
"@reddb-io/cli": patch
---

Reclaim unpacked npm platform package size headroom under the 95 MiB release budget by enabling fat LTO (`codegen-units = 1`, `opt-level = "z"`) on the `reddb-io-node` embedded cdylib, adding safe `mold` section GC/ICF (`--gc-sections`, `--icf=safe`) on Linux release builds, and stripping non-allocatable `.comment`/`.note*` sections on Linux native binaries and Node addons without altering the `red` server's `opt-level = 3` / PGO / fat LTO release profile (`B-76b`).
