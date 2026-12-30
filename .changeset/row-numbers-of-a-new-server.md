---
"@reddb-io/cli": patch
---

After a server joined or left a cluster, or came back with an empty disk, a server could give a new row the internal number (`rid`) of an existing one. If both rows then came to the same server, one of them was lost (B-1176). The numbers now begin above all earlier ones at every start.
