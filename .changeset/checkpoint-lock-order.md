---
"@reddb-io/cli": patch
---

Fixed a deadlock that could stop writes when a background checkpoint was preparing changes while another checkpoint published them.
