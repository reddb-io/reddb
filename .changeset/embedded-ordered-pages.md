---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

Read small ordered integer pages through eligible indexes and reduce in-memory result cache bookkeeping. The native Node driver reuses prepared point reads in eligible SQL transactions, shares background maintenance, and reports checkpoint errors on close.
