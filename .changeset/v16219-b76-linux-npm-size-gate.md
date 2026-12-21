---
"@reddb-io/cli": patch
---

chore(release): optimize `drivers/node` release profile (`opt-level = "s"`, thin LTO, `strip --strip-unneeded`) and enforce a 95 MiB unpacked package size budget in `npm-platform-packages` and `release.yml` so `@reddb-io/red-*` packages publish reliably without registry delays.
