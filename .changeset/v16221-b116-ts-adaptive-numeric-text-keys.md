---
"@reddb-io/cli": patch
---

Preserve exact typed `TEXT` and `INT` arguments for `TS_ADAPTIVE_WINDOW` across SQL lowering and parameterized plan reuse so numeric-looking text series keys (`'0'`, `'00'`, `'01'`, `'1'`) are never coerced to integers, and handle integer arguments on native `CREATE TIMESERIES` `metric` columns explicitly without falling through into `tags["metric"]` (`B-116`).
