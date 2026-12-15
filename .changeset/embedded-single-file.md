---
"@reddb-io/cli": patch
---

Keep new C ABI and embedded Python databases self-contained after close. These drivers can still open databases created with disk paging. The engine default for new standalone local stores remains automatic paging.
