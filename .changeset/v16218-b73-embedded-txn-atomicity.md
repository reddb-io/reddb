---
"@reddb-io/cli": patch
---

Fix embedded single-file multi-action transaction atomicity by packing multi-action embedded WAL commits into a single checksummed `RDBETXB1` transaction batch envelope per V3 WAL frame, validating the entire envelope and decoding all sub-actions before applying any mutation on replay, preserving backward compatibility with legacy single-action V3 frames, and triggering foreground embedded WAL overflow recovery before background async flushes stall against a full ring.
