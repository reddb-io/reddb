---
"@reddb-io/cli": patch
---

`KV PUT` stays fast after a checkpoint. It looked for older entries of the key among all entries changed since the last checkpoint, so each one took longer than the one before. Reads of one configuration key had the same cost.
