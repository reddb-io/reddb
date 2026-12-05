# Paged HASH postings for text joins

The direct RQL join from the numeric benchmark ran unchanged with a TEXT
owner key. Both binaries read copies of the same fixture with 16,000
documents, 3,072-byte bodies, and nine table keys. Eight keys each matched
two documents. The UTF-8 keys contained accented characters. The harness
ran six alternating fresh-process pairs and eight warm requests per
process, with the result cache disabled in bounded paged storage.

| Metric | Before | Text postings |
| --- | ---: | ---: |
| First request, median | 667.91 ms | 11.86 ms |
| Warm request, median | 627.45 ms | 9.12 ms |
| First request peak RSS, median | 201.69 MiB | 52.39 MiB |
| First request process reads, median | 75.09 MiB | 720 KiB |

The 108 timed responses all matched the expected 16 ordered rows. A
separate trace recorded 16 postings for the candidate. The previous binary
reopened a copy of the text projection checkpoint and produced the same
results. The process counters include cached reads. The Windows file cache
could stay warm across RedDB launches.
[Full observations](../../../bench/results/paged-hash-text-join-2026-12-01/comparison.json)

The candidate file was 848 KiB larger after publication. The preparation
checkpoint requests took 390 ms and 550 ms for the before and after copies,
respectively. These are single observations that include the cost of first
publishing the new projection.

## Text equality and compatibility

The projection hashes the join's existing textual representation as UTF-8.
Type tags separate numeric keys from text digests. The indexed join still
checks complete values against its original equality rules, so a shared
digest cannot create a false match. The text digest preserves exact
spelling, including case, combining characters and whitespace.

A numeric-only batch can still use the original projection. The next
checkpoint publishes the new projection identity. A release check against
the prior 16,000-document numeric fixture used 16 postings both before and
after that checkpoint. The text checks covered empty values, duplicate
keys, NFC and decomposed forms, apostrophes, spaces, numeric and boolean
lookalikes, JSON text, and a native EMAIL joined to document text.

The release build and Cargo check ran sequentially with two jobs. The
focused Rust reopen regression was linked against the release library.
