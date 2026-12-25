---
"@reddb-io/cli": patch
---

Fixed `POST /checkpoint` failing with "invalid page ownership epoch" while another checkpoint was preparing large rows.
