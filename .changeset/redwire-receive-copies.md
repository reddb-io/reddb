---
"@reddb-io/client": patch
"@reddb-io/sdk": patch
---

Assemble fragmented RedWire responses directly into the client's owned payload.
The legacy SDK reader also avoids repeatedly joining incomplete frames and
rejects truncated reads when the connection closes. Wire bytes are unchanged.
