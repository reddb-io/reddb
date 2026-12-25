---
"@reddb-io/cli": patch
---

A database with many `UPDATE`s grows more slowly on disk. Every save now removes the replaced versions of the changed rows before it writes them. Before, saves that a statement took itself, and all tables except the one whose changes began the save, wrote these versions to the file first.
