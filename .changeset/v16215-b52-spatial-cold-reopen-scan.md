---
"@reddb-io/cli": patch
---

Fix `SEARCH SPATIAL BBOX`, `RADIUS`, `WITHIN POLYGON`, and `NEAREST` silently missing paged-out B-tree rows after cold reopen (`B-52`): update `scan_collection_with_candidates` to fetch selective H3 candidate IDs directly across resident overlay and paged backing in ascending `EntityId` order and stream full scans through `SegmentManager::try_for_each_entity`, and resolve document `RDOC` spatial columns in `h3_nearest_candidate_ids`.
