---
"@reddb-io/cli": patch
---

On a new server, a user with the role `read` or `write` can read the columns of a table before the first `GRANT` or access policy. Before, `SELECT amount FROM sales` was refused, although the role allows it (B-869).
