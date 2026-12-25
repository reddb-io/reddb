---
"@reddb-io/cli": patch
---

When a server of a cluster does not answer and another one takes over its copy of the data, the new copy now has every confirmed write. Before, writes that were confirmed while the rows were copied could be missing on the new copy. If the owner of the data died a moment later, they were lost (B-1162).

If two copies are missing, they are now replaced one after the other. If a new copy disappears before it is ready, another server takes its place.
