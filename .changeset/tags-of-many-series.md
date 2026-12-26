---
"@reddb-io/cli": patch
---

A query on a time series with many different sets of tags reads the list of these sets once instead of once for every point. Writing points with a new set of tags no longer gets slower with the number of sets already there.
