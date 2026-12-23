---
"@reddb-io/cli": patch
---

ASK no longer fails when the data it looked up fills the prompt. It shortens long look-up results to fit, and keeps a reply when the provider counts more prompt tokens than RedDB estimated.
