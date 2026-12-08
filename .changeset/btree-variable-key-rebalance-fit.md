---
"@reddb-io/cli": patch
---

Keep B-tree interior pages within one page when deletes rebalance trees with keys of very different lengths. A delete could refresh a parent separator to a longer key, rotate a longer key through a full parent, or merge pages whose separators no longer fit, and an interior split could leave almost every long separator on one side. Each refused with "interior rebuild overflowed page" after the leaves were written, and the store fenced writes on every reopen. Rebalancing now keeps the old separator, skips a borrow or leaves a page underfull when the rewrite would not fit, and an interior split balances bytes when its count midpoint would not fit. An interior page is never left without a separator: its sibling lends an edge child and the parent splits if needed. Cursors and sorted inserts step over empty leaves left by earlier builds, and a leaf emptied under a separator-less page is removed.
