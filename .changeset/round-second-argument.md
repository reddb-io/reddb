---
"@reddb-io/cli": patch
---

`ROUND(value, places)` now rounds to the given number of decimal places. The second argument was ignored before, so `ROUND(2.345, 2)` returned 2 instead of 2.35. Negative places round whole numbers, for example `ROUND(1234, -2)`. `ROUND`, `FLOOR` and `CEIL` now also round `DECIMAL` values, which came back unchanged.
