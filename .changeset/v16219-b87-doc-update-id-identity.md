---
"@reddb-io/cli": patch
---

Fix `DOCUMENT` `UPDATE ... WHERE id = <numeric|numeric-text>` target resolution (`B-87`) so user JSON `"id"` fields are never misrouted through the physical `EntityId` shortcut, preserving exact index/scan matching across single, duplicate, and `rid`-colliding documents while keeping explicit `rid` / `entity_id` / `_entity_id` system-identity lookups intact.
