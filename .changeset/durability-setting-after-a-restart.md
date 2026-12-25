---
"@reddb-io/cli": patch
---

A durability that you set with `SET CONFIG durability.mode` also counts after a restart. Before, a server with `REDDB_DURABILITY=async_window(1000)` went back to that mode, and a crash could lose confirmed rows. If you start the server with another `REDDB_DURABILITY`, that one counts. `PUT /config/durability.mode` now changes the mode too, and `SHOW CONFIG` shows the mode in use. After such a server is switched to `sync`, a write no longer takes a full second. If you set a mode with an earlier version, set it once again.
