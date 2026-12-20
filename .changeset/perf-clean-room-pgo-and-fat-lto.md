---
"@reddb-io/cli": patch
---

Add Clean-Room Profile-Guided Optimization (PGO) + `[profile.release-pgo]` (`opt-level = 3`, `lto = "fat"`, `codegen-units = 1`, `strip = "symbols"`) for Linux release server binaries (`linux-x86_64`, `linux-aarch64`, `linux-x86_64-static`, `linux-aarch64-static`) via `scripts/ci/pgo-train.py`, while keeping ESP32 `nano`, browser WASM, `reddb-io-ffi`, and `red_client` untouched, and add transient Maven Central retry/backoff to Java/Kotlin Gradle native driver tests.
