---
"@reddb-io/cli": patch
---

Writers can continue while RedDB reads a page from disk or builds a GROUP BY projection from saved rows. An open physical cursor keeps the rows and metadata it captured when it opened.
