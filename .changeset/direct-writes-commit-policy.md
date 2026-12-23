---
"@reddb-io/cli": patch
---

More writes now wait for the replicas that `RED_PRIMARY_COMMIT_POLICY` asks for. Before, they reported success as soon as the primary had stored the write:

- the HTTP calls that write to a collection without SQL, such as `POST /collections/{name}/rows`, and `POST /streams/input`
- writes in `POST /query/stream`
- **every write over the Postgres protocol**, also `COPY ... FROM STDIN` and `COMMIT`; only statements with values sent separately waited already
- the gRPC call `PatchEntity`

With `ack_n` or `quorum`, these writes take longer than before. If the replicas do not confirm in time, the answer is `commit_uncertain` (HTTP 504): the write is stored on this server but not confirmed. The default policy `local` is not affected.
