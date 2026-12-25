---
"@reddb-io/cli": patch
---

A `TIME` column no longer accepts text that is no time in a condition. `DELETE … WHERE opens <> 'soon'` could remove every row. It is an error now, as it already is for dates and numbers. `'24:00:00'` and milliseconds such as `'10:00:00.5'` still work.
