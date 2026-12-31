---
"@reddb-io/cli": minor
---

Wire real placement policies, observed peer disk volumes, range size estimates, and move/abort cooldown history into the live placement advisor, and add cluster placement policy CRUD (`GET`/`PUT /cluster/placement/policy`) and guarded advice apply (`POST /cluster/placement/advice/apply`) admin HTTP APIs.
