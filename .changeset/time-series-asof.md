---
"@reddb-io/cli": minor
---

Use ASOF JOIN to match each row with the latest right-hand timestamp at or before it, optionally within one equality key. ASOF LEFT JOIN also keeps unmatched rows. The largest right-hand row ID wins timestamp ties.
