---
"@reddb-io/cli": patch
---

Check large paged SQL replicas one record at a time during background repair. Reuse verified row hashes across ranges without retaining the payloads. Keep cold scans out of elections and use a separate time budget for bulk verification.
