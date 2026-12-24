# ADR 0088 — A router in front of the ASK planner

Status: accepted
Date: 2026-12-22
Amends: ADR 0068 sections 1 and 2

## Context

The ASK planner gets every question with one long prompt and all of its tools. It answers many
questions with the wrong kind of work: it searches for data when the person asked how to do
something, and it fails on requests to change data. In a test with 175 new questions over a sample
database, ASK answered 41% correctly. With one small decision before it, and a prompt and tools per
path, a small chat model reached 89% and a decision model 82%.

## Decision

1. **One decision before the planner.** It picks a path, a language, help pages and collections from
   closed lists that RedDB supplies. Anything outside those lists is dropped.
2. **A decision model by default.** `systemone` asks a model that scores the listed options and
   writes no text (`POST /systemone`), so it cannot invent one, and it answers in a fraction of a
   second. `chat` asks the planner's own model with the same contract, for installations that cannot
   send the question and the names to a second provider. An administrator turns either one on.
3. **The decision sees no rows.** It gets names, columns and descriptions of collections in the
   caller's scope. This widens ADR 0068 section 1, where only the word match's slice reached a
   model. Large catalogs are cut to the prompt limit, the word match's finds first.
4. **Paths that need no data skip the planner.** How-to questions and change requests get a short
   prompt with help pages. Secret, unrelated and unclear questions get a fixed reply. A change
   request may first look records up, at most twice, with read-only queries that run as the caller.
   Without a look it may not say that a record is missing.
5. **ASK still writes nothing.** A change request returns proposed statements in the `suggestion`
   envelope of ADR 0068 section 2, with intent `change`.
6. **Doubt means the planner.** An unsure, invalid, slow or failed decision leaves the question to the
   planner, exactly as without a router. So does one that contradicts itself: "unrelated to this
   database", yet a collection fits.
7. **Help pages come from the docs.** They are generated from the examples in `docs/` that the
   production parser accepts, and a test fails when they are stale.
8. **Off by default** (`ai.ask.router = off`).

## Consequences

- Questions about data pay for one extra model call until they get paths of their own.
- A wrong path gives a wrong kind of answer, but never a write and never wider access.
- An example in the docs that RedDB rejects does not reach a help page.
