---
"@reddb-io/cli": patch
---

When two acknowledgments for a FANOUT group commit together, RedDB now removes the superseded offset or per-message acknowledgment. Previously, reopening the database between batches could leave more records behind each time. As the group advances, RedDB also removes older acknowledgments it can verify are already covered by the group offset.
