---
"@reddb-io/cli": patch
---

A primary no longer searches its stored settings for the timeline number at every commit (B-696). The search went through one entry per table and policy and held up the other writers. The number can't change while a primary runs, so it is now read once at the start.
