---
"@reddb-io/cli": patch
---

Counters (`POST /ec/<collection>/<field>/add`, `sub` and `set`) refuse rows they can't change. Until now they answered `ok: true` for every row, but the amount never reached rows created with SQL or over HTTP, documents or keys. If you used counters, compare the fields with the amounts in the collection `red_ec_tx_<collection>_<field>`. To count something, use `UPDATE t SET n = n + 1 WHERE ...`, which is atomic. Requests without `id` or `value` are refused too.
