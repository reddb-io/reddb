---
"@reddb-io/cli": patch
---

The JavaScript SDK now opens standard Windows file URIs such as `file:///C:/data/app.rdb`. They previously failed with a path syntax error. `file://C:/data/app.rdb` still works.
