---
"@reddb-io/cli": patch
---

Settings that had no effect now count. `REDDB_HTTP_HANDLER_TIMEOUT_MS` and `REDDB_HTTP_RETRY_AFTER_SECS` are read (B-507). The stored `logging.level`, `logging.format` and `logging.keep_days` count from the next start (B-660). The configuration file sets the values of a new database, and the log names the settings of the file that don't count (B-578). The server warns about variables that earlier documentation named and nothing reads, such as `RED_REPLICATION_MODE` (B-661). Log entries return objects and lists as they were sent (B-641).
