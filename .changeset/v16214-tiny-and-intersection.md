---
"@reddb-io/cli": patch
---

Add adaptive tiny/sorted multi-index AND intersection (`IndexStore::intersect_candidates`, `selection/README.md` §3): short-circuit empty inputs, use verified-sorted binary search (`small <= big / 64`) or a stack-only 64-bucket unordered bitset (`small <= 64`, chain `<= 4`) before falling back to admitted 64-bit Roaring bitmaps, and avoid redundant `HashSet` + re-sort roundtrips on equality-only intersections.
