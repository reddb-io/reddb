---
"@reddb-io/cli": patch
---

A view that is a `JOIN`, joined again inside a subquery, gives its rows (B-906). Before, `IN (SELECT ... JOIN view ...)` found nothing when the view wrote its columns without `AS`.
