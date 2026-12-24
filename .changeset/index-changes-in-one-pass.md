---
"@reddb-io/cli": patch
---

Updating and deleting rows saves faster: the changed entries of an index page are written together, and rows next to each other are removed together.
