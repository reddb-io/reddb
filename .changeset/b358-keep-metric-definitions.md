---
"@reddb-io/cli": patch
---

`CREATE METRIC`, `ALTER METRIC` and `CREATE SLO` keep the definitions that already exist. From v1.61.0 to v1.62.23, metrics, SLOs and event schemas disappeared from the lists once a checkpoint had moved them to disk, and the next new definition replaced all earlier ones. If you defined metrics or SLOs on one of these versions, check the lists `red.analytics.metrics` and `red.analytics.slos` after the upgrade, and create the missing ones again.
