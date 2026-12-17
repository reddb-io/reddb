---
"@reddb-io/cli": patch
---

Replan a managed cluster query when a cached connection to the old owner fails before the transport takes a single request frame. A pending body, an emitted frame or a reply timeout still leaves the outcome uncertain.
