---
"@reddb-io/cli": patch
---

A primary and a replica can open the files of a single server. Until now they refused them with "prepared disk-resident database requires a disk-resident writer", so a single server could not become a primary.
