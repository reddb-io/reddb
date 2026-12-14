# Durable versioned UPDATE

The experiment tests whether RedDB should combine the ordered B-tree overlay
operations for an UPDATE that leaves the indexed key intact. The old physical
posting and new physical posting still both need maintenance. The candidate
would reuse one projection and take one overlay write lock per eligible
index. The measurement separates the ordered overlay from the equality
sidecar and durable write path. The hypothesis comes from PostgreSQL heap-only
updates, as implemented in [pgrust](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/access/heap/heapam/src/dml.rs#L3271).

The agreed entry criterion is at least 15% of runtime UPDATE time in the
ordered overlay in the primary case. The primary case updates an unindexed
payload in 128 statements of 64 rows on a 100,000-row table with four secondary
B-trees. If the experiment reaches the criterion, the next comparison uses
nine alternating reference/candidate pairs. It requires at least 5% lower
end-to-end p50, a paired 95% bootstrap interval showing an improvement, and at
most 5% regression on the p50, observed p95 and sampled RSS controls.

## Decision

The ordered overlay accounted for **0.12%** of internal UPDATE time in
the primary case. The primary run spent 49 ms on ordered postings and
72 ms on the equality sidecar across all 128 requests. The entry criterion
limits this delivery to the benchmark and diagnostic evidence.

An additional run selected the exact same rows by a range on the indexed
`k2` column. The payload, number of requests and four secondary B-trees
were the same. Each run used a fresh copy of the same checkpointed fixture.

| Instrumented scenario | HTTP p50 | HTTP p95 | HTTP p99 | Internal UPDATE time, sum | Persistence share | Ordered overlay share | Peak sampled RSS | Encoded WAL |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Range on `id` | 333.07 ms | 411.78 ms | 4.62 s | 41.87 s | 5.65% | 0.12% | 172.61 MiB | 2,477,867 B |
| Range on indexed `k2` | 31.88 ms | 87.58 ms | 12.19 s | 4.55 s | 67.08% | 1.05% | 170.73 MiB | 2,427,716 B |

The indexed predicate reduced median latency by about 10× in this
diagnostic and increased the observed p99. The ordered-overlay time was
similar in both runs. This points to target selection as a higher-value
investigation for the original predicate. With the indexed predicate,
durable publication was the largest measured phase. These were single
process runs on a shared AMD Ryzen 5 3600 host with Windows and NTFS.
Builds and other processes shared the host. Treat the tails as sample
observations and the phase shares as attribution for this workload.
[ID range samples](../../../bench/results/versioned-update-2026-11-30/profile-id-range.json)
· [Indexed range samples](../../../bench/results/versioned-update-2026-11-30/profile-indexed-range.json)

## Uninstrumented reference

Each case updates 8,192 of 100,000 rows with WAL-durable acknowledgements.
The fixture declares `id` as its primary key. The counts below refer to the
secondary B-trees on `k1` through `k4`. A batch case uses 128 requests. A bulk
case uses one request.

| Secondary B-trees | Update | Reader | HTTP p50 | HTTP p95 | Rows/s | Peak sampled RSS |
| ---: | --- | --- | ---: | ---: | ---: | ---: |
| 0 | Batch payload | Off | 379.80 ms | 501.51 ms | 149 | 113.7 MiB |
| 1 | Batch payload | Off | 331.33 ms | 691.38 ms | 153 | 130.1 MiB |
| 1 | Batch indexed key | Off | 316.00 ms | 593.53 ms | 144 | 133.2 MiB |
| 4 | Batch payload | Off | 312.27 ms | 380.82 ms | 157 | 167.2 MiB |
| 4 | Batch indexed key | Off | 317.55 ms | 438.47 ms | 140 | 170.1 MiB |
| 0 | Bulk payload | Off | 7.61 s | — | 1,077 | 132.3 MiB |
| 1 | Bulk payload | Off | 10.97 s | — | 747 | 149.0 MiB |
| 1 | Bulk indexed key | Off | 16.75 s | — | 489 | 148.7 MiB |
| 4 | Bulk payload | Off | 25.47 s | — | 322 | 202.4 MiB |
| 4 | Bulk indexed key | Off | 14.33 s | — | 572 | 198.9 MiB |
| 4 | Batch payload | On | 313.44 ms | 579.55 ms | 161 | 174.2 MiB |
| 4 | Bulk payload | On | 8.58 s | — | 954 | 254.7 MiB |

All twelve cases verified row values and recovery. The bulk payload case
with a reader exceeded the initial 30-second handler deadline during the
post-recovery checkpoint. A fresh run of that case passed with a 120-second
handler limit during recovery. Timed writes used the 30-second limit.
The variation across cases on this shared host warrants independent runs
before drawing conclusions about relative throughput.
[Reference samples and retry record](../../../bench/results/versioned-update-2026-11-30/reference.json)

## Compatibility

- The pinned v1.43.19 source build opened a single-file database created by
  the released v1.43.10 executable with four secondary B-trees. It updated
  64 of 256 rows, kept the public row identity, and verified all values
  and the indexed lookups after process kill, recovery and checkpoint.
  [Compatibility samples](../../../bench/results/versioned-update-2026-11-30/compat-14310.json)
- The PostgreSQL 18.6 differential run covered 1,580 upstream statements
  across aggregates, joins and DISTINCT with the original setup. There
  were 203 matching outcomes including commands and SQLSTATEs, 118 other
  divergences, 1,068 RedDB rejections and 191 missing-relation results.
  The setup gap cascades into the upstream scripts. With the portable
  fixture, 23 of 36 focused probes matched row values, with metadata
  differences kept in the counts.
  [Differential counts](../../../bench/results/versioned-update-2026-11-30/postgres-parity.json)
- A preliminary 256 MiB serverless run used resident secondary indexes.
  Reopening its 100,000-row fixture with four B-trees failed memory
  admission. The paged-index measurement uses the supported embedded
  single-file configuration with bounded disk residency and 1 GiB.
- `cargo check --release --locked --bin red` passed. The selected storage
  and native snapshot suites passed 19 of 21 tests. Two failures reproduced
  from the reference engine on Windows. The cold-catalog test could not
  reuse a page after a deliberately induced proof failure. The shrunk-tree
  test exceeded the 30-second fixture preparation deadline. A manual run
  of the same release test child reached its marker in 87.5 seconds. After
  forced process termination, reopening returned exactly the expected row
  with RID 5000.

## Reproduce

Run from a disposable checkout on Windows or Linux with Python and
`psutil`. Build the reference and save it outside `target` before building
the optional diagnostic binary. Use separate output directories for each
invocation. The following commands use PowerShell and the pinned reference
`3ba44e0b392067a658405bfecdb0b481347c9b43`.

```powershell
$base = '3ba44e0b392067a658405bfecdb0b481347c9b43'
$lab = Join-Path $env:TEMP 'reddb-versioned-update'
New-Item -ItemType Directory -Path $lab -Force | Out-Null
cargo build --release --locked --bin red
Copy-Item target/release/red.exe "$lab/red-main.exe"
python bench/query/versioned_update.py --baseline "$lab/red-main.exe" --baseline-revision $base --rounds 1 --out "$lab/reference"

git apply --check bench/query/versioned_update_profile.patch
git apply bench/query/versioned_update_profile.patch
cargo build --release --locked --bin red
Copy-Item target/release/red.exe "$lab/red-profile.exe"
git apply --reverse bench/query/versioned_update_profile.patch
python bench/query/versioned_update.py --baseline "$lab/red-profile.exe" --baseline-revision $base --rounds 1 --main-only --fixtures-from "$lab/reference" --out "$lab/profile"
python bench/query/versioned_update.py --baseline "$lab/red-profile.exe" --baseline-revision $base --rounds 1 --main-only --indexed-target --fixtures-from "$lab/reference" --out "$lab/profile-indexed"
```

To verify the old-file fixture, save the released v1.43.10 Windows binary
as `$lab/red-v1.43.10.exe` and run the current binary on its output.

```powershell
python bench/query/versioned_update.py --baseline "$lab/red-main.exe" --baseline-revision $base --rounds 1 --main-only --rows 256 --updated 64 --batch 8 --seed-with "$lab/red-v1.43.10.exe" --out "$lab/compat"
```

The release build and focused test commands were

```powershell
cargo check --release --locked --bin red
cargo test --release --locked --no-fail-fast -p reddb-io-server --test cold_catalog --test index_mvcc_fault_recovery --test pager_allocation_recovery --test pager_flush_memory --test physical_delete_root_publication --test positional_row_update_reopen -- --test-threads=1
cargo test --release --locked -p reddb-io-server --test vacuum_snapshot_horizon -- --test-threads=1
```

The two binaries use the same storage code. The diagnostic build adds elapsed
time probes and byte counters. It counts encoded embedded and sidecar WAL
records, excluding preallocated space. Its ordered and equality timers are
subsets of secondary-index maintenance. Its per-statement timing and process
I/O counters are kept separate from the uninstrumented results.

The workflow uses the normal loopback HTTP query endpoint, single-file paged
storage with bounded disk residency, grouped durable WAL (`sync`), and a
fixed 1 GiB memory budget. The checker reads the full table and verifies
secondary-key lookup and range results before process kill, after reopening,
and after another checkpoint and reopen. The optional reader checks an
unaffected row from a second connection. The script retains samples, binary
hashes and logs in the specified output directory. A bulk case has one
request per round, so its p95 and p99 within that round are the same observation.
