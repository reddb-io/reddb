---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

Add an opt-in factual ASK review that can cite additional read-only queries and trace each added source to the original question.

Use `ASK '...' EFFORT LOW` through `EFFORT XXHIGH` to choose a plan budget under the server's step limit. Factual answers report the effective budget and steps used.

Add an optional `BUDGET` in USD for estimated per-turn model spending, independent of `EFFORT` or `STEPS`. Budgeted answers report the limit and cumulative estimate.
