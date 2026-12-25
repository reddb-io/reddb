---
"@reddb-io/cli": patch
---

An `INSERT` that the server could not write to its log no longer leaves rows behind: rows of a table `WITH EVENTS`, rows with `WITH EXPIRES AT`, and several points of a time series in one statement stayed visible until the next start, although the statement had returned an error. (B-933)
