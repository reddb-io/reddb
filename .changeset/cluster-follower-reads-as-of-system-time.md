---
"@reddb-io/cli": minor
---

Support `AS OF SYSTEM TIME` follower reads with RQL relative/absolute/`follower_read_timestamp()` syntax, backward-compatible v14 `EntityAux::delete_hlc` encoding, half-open HLC MVCC visibility on non-VCS tables, bounded MVCC follower-read retention floor, mirror logical-apply HLC preservation, and `cluster::follower_read` safe-time eligibility and metrics APIs.
