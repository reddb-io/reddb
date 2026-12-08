---
"@reddb-io/cli": patch
---

Keep B-tree interior pages within one page when deletes rebalance trees with keys of very different lengths. A delete could refresh a parent separator to a longer key, rotate a longer key through a full parent, or merge pages whose separators no longer fit; an interior split balanced key counts instead of bytes. Each refused with "interior rebuild overflowed page" after the leaves were written, and the store fenced writes on every reopen. Rebalancing now keeps the old separator, skips the borrow or leaves the page underfull when the rewrite would not fit, and interior splits balance bytes.
