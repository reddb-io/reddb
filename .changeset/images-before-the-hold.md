---
"@reddb-io/cli": patch
---

Writers wait a shorter time while the server saves its data. A save keeps the old image of every page it is about to change, and with many tables and changes spread over them it wrote most of these images while all writers waited. Now it writes them before, beside the writers, and takes its free pages then too.
