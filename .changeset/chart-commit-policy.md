---
"@reddb-io/cli": patch
---

**Helm chart 0.4.4:** `replication.commitAckN` and `replication.commitDeadlineMs` now work. Before, they set variables that the server doesn't read, and `commitPolicy: ack_n` kept the pods from starting.

- `commitPolicy: ack_n` with `commitAckN: 2` waits for two replicas. `commitPolicy: ack_n=2` still works.
- `commitDeadlineMs` is how long a write waits for the replicas. **If you already set it, it takes effect with this version.** The default stays 5000.
- The chart refuses `commitAckN` without `commitPolicy: ack_n`, and a `commitPolicy` that the server doesn't support. One of them is `remote_wal`, which our example named: a primary with it refuses every write.
