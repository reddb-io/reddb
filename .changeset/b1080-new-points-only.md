---
"@reddb-io/cli": patch
---

A checkpoint now writes only the new and changed points of a time series. Before, every checkpoint wrote the whole time series again while the writers waited, so loading points got slower the larger it was.
