---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

Add an opt-in factual ASK review that can cite additional read-only queries and trace each added source to the original question.

Use `ASK '...' EFFORT LOW` through `EFFORT XXHIGH` to choose a plan budget under the server's step limit. Factual answers report the effective budget and steps used.
