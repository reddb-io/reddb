---
"@reddb-io/cli": patch
---

Amortize outbox-backed primary logical WAL projection barriers (eliminating per-commit dual projection `fdatasync`s and OS thread spawns while preserving strict outbox-backed crash durability) and expose live CPU/RAM/I/O resource saturation and projection efficiency metrics on `GET /metrics`.
