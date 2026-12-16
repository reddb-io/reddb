---
"@reddb-io/cli": patch
---

A restarted cluster hot mirror can resume from the owner's logical WAL again. The content check compared a row without metadata against the same row with an empty metadata map and always failed, so every resume fell back to a full range snapshot. Storage formats and wire protocols are unchanged.
