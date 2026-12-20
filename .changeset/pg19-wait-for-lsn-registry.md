---
"@reddb-io/cli": patch
---

Add PostgreSQL 19-style `LsnWaitRegistry` (`crates/reddb-server/src/replication/lsn_wait.rs`) and `RedDBRuntime::wait_for_lsn`, replacing broad `Condvar::notify_all()` broadcasts on replica replay with a lock-free `AtomicU64 min_waited_lsn` fast path and binary min-heap targeted wakeup (O(log W), zero thundering herd, and zero-lost-wakeup `SeqCst` ordering across concurrent waiters, timeouts, term changes, and online rebootstraps).
