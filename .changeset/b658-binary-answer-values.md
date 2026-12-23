---
"@reddb-io/cli": patch
---

Binary answers over RedWire no longer return `NULL` for stored values of many column types, for example `BIGINT`, `DECIMAL`, `DATE`, `UUID`, `BLOB`, `EMAIL`, `JSON` and `VECTOR` (B-658). This affected `query_binary_with` of the Rust client and prepared statements. The stored data was right. Whole numbers now come back as integers, and the other types as text, as in the JSON answer. Clients need no update. Passwords and secrets stay hidden, as `***`.
