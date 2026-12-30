---
"@reddb-io/cli": patch
---

ASK limits exploratory SQL samples to 20 rows, reads resident data in batches and releases intermediate results before calling the model. Final queries keep their requested result size, and exact aggregates still use every matching row.
