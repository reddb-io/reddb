---
"@reddb-io/cli": patch
---

Validate SQL literals for native columns and preserve their declared value type during writes. UUID, MACADDR, IPADDR, reference and DECIMAL_TEXT columns now use their native representation. Malformed literals return a conversion error.
