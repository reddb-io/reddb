---
"@reddb-io/cli": patch
---

A fast load into a new table no longer stops for up to 0.6 seconds when the server saves the table for the first time. The server prepares that save while clients write; when they wrote as fast as it could follow, it threw the prepared pages away and wrote the whole table again, with all writers waiting. The same stop could come when a job of the server itself, such as the one that deletes old rows, was the first to find the table due for that save. It now leaves the save to the thread for saves, as the statements of clients do.
