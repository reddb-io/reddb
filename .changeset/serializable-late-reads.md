---
"@reddb-io/cli": patch
---

`BEGIN ISOLATION LEVEL SERIALIZABLE` now also refuses a write skew when one transaction reads a row only after the other transaction changed it and committed. Before, both transactions could commit.

The server now frees the lists of rows that a serializable transaction read as soon as no serializable transaction needs them. Before, it kept them as long as any transaction was open, so a busy server could keep them for good. The memory for these lists now counts in the reported memory for rows.
