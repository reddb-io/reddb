---
"@reddb-io/cli": patch
---

The Helm chart now requires a persistent volume per cluster member and rejects conflicting cluster and serverless storage settings. Before upgrading an ephemeral cluster, preserve its data and migrate to a persistent StatefulSet. Existing persistent clusters keep their claim names and sizes.
