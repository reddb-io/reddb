---
"@reddb-io/cli": patch
---

When the parser rejects the query that `ASK` wrote, the AI model now gets the parser's error and one new try, even on the last planning step.
