---
"@reddb-io/cli": patch
---

Make Prometheus remote write honor the configured replica commit policy and safely retry the original batch after an uncertain acknowledgement.
