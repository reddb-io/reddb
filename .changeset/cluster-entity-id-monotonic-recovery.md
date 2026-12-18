---
"@reddb-io/cli": patch
---

Prevent cluster-prefixed `EntityId`s from higher-tagged peers (`tag << 48 | seq`) from overwriting a lower-tagged node's 48-bit sequence counter during boot/WAL recovery and manifest restore, eliminating post-restart `Segment(AlreadyExists(EntityId))` collisions.
