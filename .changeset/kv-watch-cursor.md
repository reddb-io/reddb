---
"@reddb-io/cli": patch
"@reddb-io/client": patch
---

Resume HTTP key and prefix watches after pages with no matching changes. The JavaScript client exposes the scanned position through an optional `onCursor` callback after the page is consumed. Invalid `since_lsn` values now return HTTP 400.
