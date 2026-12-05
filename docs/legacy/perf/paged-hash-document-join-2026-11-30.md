# Paged HASH postings for document joins

The direct RQL statement from the original multimodal benchmark ran unchanged
on both binaries. The checkpointed fixture contains 16,000 documents with
3,072-byte bodies and a table with nine numeric keys. Six alternating pairs
used fresh RedDB processes, followed by eight warm requests per process. The
engine result cache was disabled. The Windows file cache could stay warm.
Process read bytes are operating-system counters and can include cached I/O.
Peak RSS is the sampled resident memory of the entire server process.

| Metric | Before | Paged postings |
| --- | ---: | ---: |
| First request, median | 912.40 ms | 10.71 ms |
| Warm request, median | 772.70 ms | 10.44 ms |
| First request peak RSS, median | 201.19 MiB | 52.46 MiB |
| First request process reads, median | 75.13 MiB | 656 KiB |

All 108 timed responses returned the same 16 rows in order. An untimed trace
confirmed 16 postings for the candidate join. The old release binary also
reopened a copy of the candidate checkpoint and returned the same rows. Both
copies started from the same file. After each binary's preparation checkpoint,
the candidate file was 448 KiB larger. The two preparation checkpoint requests
took 413 ms and 688 ms in this capture. These are single observations during
projection publication, with no steady-state checkpoint comparison.
[Raw observations](../../../bench/results/paged-hash-document-join-2026-11-30/comparison.json)

## Lookup and coverage

A paged single-field HASH index on a document collection can publish a
companion projection of numeric join keys and physical RIDs. The keys use
the numeric equivalence class of the existing indexed join. Exact comparison,
including integer precision, still runs in the join. The published generation
supplies the keys and RIDs in one bounded batch. The executor fetches those
RIDs in physical order, applies snapshot and expiry visibility, and invokes
the existing join on the reduced input.

This path applies to eligible numeric equijoins between a plain table and a
document collection. It can prune the document input on either side of an
inner join, or on the non-preserved side of an outer join. It accepts up to 64
probe rows and 256 postings. It uses the regular scan for uncovered documents,
including legacy JSON and literal dotted keys that could shadow an alias.
It also falls back for dirty or unpublished index generations, incompatible
snapshots, tenant and RLS reads, and candidates outside the read budget. The
companion is optional and has its own projection identity. A compatible
checkpoint publishes it for an existing collection.

Ten additional release checks compared the full ordered results on both
binaries. Inner joins in both orientations and the eligible outer joins took
the postings path. Full outer and text-key joins scanned. An insert used the
scan until checkpoint, when the postings path picked up the new result. A
literal dotted key and a dropped HASH index also retained scan parity.
