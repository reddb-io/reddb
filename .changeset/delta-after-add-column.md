---
"@reddb-io/cli": patch
---

The first checkpoint after a restart that follows ALTER TABLE ADD COLUMN no longer copies the table inside the writers' wait. Its indexes, including the internal COUNT projection, were published under the identity they had before the column was appended; every row keeps its key under the new identity, so the checkpoint applies its delta to those trees and publishes them under the new one. On STG this copy held platform-db writers for 36 s.
