---
"@reddb-io/cli": patch
---

Two `UPDATE`s that change different fields of the same node or edge at the same moment both keep their change. One of them could be lost although both were answered with OK. (B-1062)
