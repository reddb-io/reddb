---
"@reddb-io/cli": patch
---

Build Windows and macOS `red` server release binaries with the hybrid `release-pgo` profile (`opt-level = "s"` + hot crates at `opt-level = 3`, fat LTO, `codegen-units = 1`, `strip = "symbols"`), expose `config.startupPolicy` (`adaptive`|`eager`|`lazy`) in the Helm chart mapped to `REDDB_STARTUP_POLICY`, and keep `charts/reddb/Chart.yaml` `artifacthub.io/images` synced with `appVersion`.
