---
"@reddb-io/cli": patch
---

Binary answers over RedWire no longer return `NULL` for stored values of many column types, for example `BIGINT`, `DECIMAL`, `DATE`, `UUID`, `BLOB`, `EMAIL`, `JSON` and `VECTOR` (B-658). This affected `query_binary_with` of the Rust client and prepared statements. The stored data was right. The values are now the same as in the JSON answer: whole numbers, `DATE`, `TIME` and durations come back as integers (a `DATE` as the days since 1970-01-01), and the other types as text. Clients need no update. Passwords and secrets stay hidden, as `***`.
