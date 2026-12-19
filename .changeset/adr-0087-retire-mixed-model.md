---
"@reddb-io/cli": minor
---

Record ADR 0087 (Canonical Collection Taxonomy & Contract v2) and retire the legacy `CollectionModel::Mixed` variant across the engine, catalog, planner, authz, and VCS layers (failing closed on legacy `"mixed"` contracts). Also fix a VCS probabilistic entity filter collision with replicated `prob_kind` state rows.
