---
"@reddb-io/cli": patch
---

Replicate empty vector and document collections at creation so replicas can read them before the first insert. Preserve vector dimensions, distance metrics, and Turbo indexing across restarts.
