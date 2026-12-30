---
"@reddb-io/cli": patch
---

A cluster of one server keeps accepting writes. Until now it refused them with `cluster owner lease expired` less than a minute after each start.
