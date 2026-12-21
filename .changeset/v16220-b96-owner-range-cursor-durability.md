---
"@reddb-io/cli": patch
---

Persist cluster owner `RangeCursor` positions durably on the owner's WAL (coalesced onto the owning collection's WAL lane and `async_window` override with zero extra fsyncs), recover persisted owner cursors on restart/catalog replay, and fail closed while advancing the owner LSN floor if a mirror ever reports a higher persisted frontier than the owner (`B-96`).
