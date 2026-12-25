---
"@reddb-io/cli": patch
---

`/health` and `/ready` no longer answer 503 after `POST /export`. Before, they did until the next checkpoint, although reads and writes worked. (B-556)
