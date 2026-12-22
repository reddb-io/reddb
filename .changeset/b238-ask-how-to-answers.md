---
"@reddb-io/cli": patch
---

`ASK` how-to questions now return the suggested statements over HTTP, gRPC and stdio, `ASK ... PLAN` returns its plan over HTTP and gRPC, and a model that calls several tools in one reply no longer makes `ASK` fail. The default of `ask.max_completion_tokens` is now 2048 instead of 1024, so a reply can be longer and cost more.
