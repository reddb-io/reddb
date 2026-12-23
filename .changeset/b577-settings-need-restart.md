---
"@reddb-io/cli": patch
---

When `logging.*` changes in the config file, the server now says that it needs a restart. Until now it reported the change as applied and kept logging as before. For the slow-query log it now names the environment variables to use, `RED_SLOW_QUERY_THRESHOLD_MS` and `RED_SLOW_QUERY_SAMPLE_PCT`; the config file never changed these values.
