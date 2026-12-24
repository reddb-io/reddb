---
"@reddb-io/cli": patch
---

`ASK` can pick a path before it plans. With `ai.ask.router = 'systemone'` (a decision model) or `'chat'` (the planner's model), how-to questions and change requests return checked statements that are never run, and secret, unrelated or unclear questions get a direct reply. It is off by default. `systemone` sends the question and the collection names, columns and descriptions to the provider in `ai.ask.router_provider`.
