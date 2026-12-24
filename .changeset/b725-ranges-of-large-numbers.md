---
"@reddb-io/cli": patch
---

Documents: a condition with two limits on a number (`score >= 300 AND score < 310`) is faster without an index when the numbers are larger than 255. The server read most documents completely to return a few. The answers are the same.
