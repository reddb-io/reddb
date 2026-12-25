---
"@reddb-io/cli": patch
---

The Python client returns large whole numbers as `int` and a `DECIMAL` as `decimal.Decimal`. Before, 123.4567 came as 1234567, and a server on another machine sent `{"$int":"9007199254740993"}` (B-1178). Over gRPC the server sends a `DECIMAL` as text, so there it stays a `str` with all its digits.
