---
"@reddb-io/cli": patch
---

Helm chart 0.4.3 works on official release images and turns auth on by default.

- **Action needed:** `auth.enabled` now defaults to `true`. Set `auth.vaultPassphrase.existingSecret`, or set `auth.enabled=false` to keep anonymous access. Clusters do not support auth yet and need `auth.enabled=false`.
- **Action needed for `primary-replica`:** replicas now replicate. Before, each one ran as a separate standalone database. When you upgrade, delete the old replica volumes, or replicas miss rows the primary wrote earlier.
- With auth on, each replica needs its own replication API key. The chart README has the steps.
- Cluster members and routers no longer crash at startup.
- `replication.commitPolicy=quorum` now sets the synchronous quorum it needs. Before, the primary rejected writes.
