# RedDB v1.61.1 server runtime comparison

**Keep glibc as the default server.** The static musl build reduced peak memory and cold downloads. On each of eight VMs its median throughput loss exceeded the 5% threshold we chose for both concurrent workloads. The client was outside this decision.

## Paired results

Changes are for musl relative to glibc. Negative throughput and positive latency mean slower requests. The control column measures the typical throughput difference between two glibc samples in the same block.

| Architecture | HTTP workload | Requests/s | Control spread | p95 latency | p99 latency |
| --- | --- | ---: | ---: | ---: | ---: |
| AMD64 | Insert, 1 connection | -6.3% | 5.3% | +7.9% | +18.8% |
| AMD64 | Point read, 1 connection | -15.6% | 1.1% | +21.9% | +19.4% |
| AMD64 | Point read, 4 connections | -31.6% | 0.9% | +51.7% | +50.1% |
| AMD64 | 90% reads, 10% inserts, 4 connections | -16.4% | 4.2% | +14.9% | +9.3% |
| ARM64 | Insert, 1 connection | -1.8% | 2.5% | +1.1% | +2.3% |
| ARM64 | Point read, 1 connection | -5.6% | 1.3% | +8.8% | +8.0% |
| ARM64 | Point read, 4 connections | -12.0% | 1.3% | +17.7% | +22.9% |
| ARM64 | 90% reads, 10% inserts, 4 connections | -13.4% | 3.8% | +7.5% | +1.6% |

Throughput fell in 47 of 48 blocks for concurrent reads and in 47 of 48 for the mixed workload. Concurrent read p95 rose in all 48. Insert results varied enough across VMs that they carry little weight in the decision.

| Architecture | CPU time, glibc / musl | Paired change | Peak RSS, glibc / musl | Paired change |
| --- | ---: | ---: | ---: | ---: |
| AMD64 | 3.89 / 5.05 s | +31.7% | 48.0 / 44.9 MiB | -6.4% |
| ARM64 | 6.02 / 6.85 s | +11.9% | 42.6 / 37.9 MiB | -11.2% |

Server process CPU time and peak RSS include startup, warmup and all four workloads through the pre-stop sample. CPU time increased and peak RSS decreased in every block.

## Compressed server images

| Architecture | Cold pull, glibc / musl | Cold saving | Executable layer, glibc / musl |
| --- | ---: | ---: | ---: |
| AMD64 | 33.00 / 25.92 MB | 7.08 MB (21.5%) | 22.30 / 25.06 MB |
| ARM64 | 35.21 / 24.92 MB | 10.29 MB (29.2%) | 24.22 / 24.06 MB |

Cold pulls sum the compressed layer sizes in the published `ghcr.io/reddb-io/reddb:1.61.1` manifests and a local multi-platform OCI export of `docker/Dockerfile.musl` from the verified static assets. MB uses decimal units. With the base already cached, replacing only the executable layer would cost 2.76 MB more on AMD64 and save 0.16 MB on ARM64. Actual updates depend on which layers change.

## Design and limits

[First run](https://github.com/reddb-io/reddb/actions/runs/49821045753) and [independent repeat](https://github.com/reddb-io/reddb/actions/runs/49822161429) used [the same benchmark revision](https://github.com/reddb-io/reddb/commit/1b7c1d95c3c4b85ae11a43336fb9b7a430d15cc3). Each run used two fresh Ubuntu 24.04 GitHub-hosted VMs per native architecture. Each job ran alone in its VM. Physical hosts may be shared. The load generator and server had separate sets of two vCPUs, keeping sibling threads together. Compare builds within each VM, since CPU models and topology differ.

* The job verified SHA-256 digests of the [v1.61.1 release assets](https://github.com/reddb-io/reddb/releases/tag/v1.61.1) and built both server images with the repository Dockerfiles. Results compare the complete release builds. They cannot isolate libc from linking, compiler target or runtime image differences.
* Each VM ran six blocks, one for every ordering of glibc (`gnu`), static musl (`musl`) and a second copy of glibc (`control`). Each sample had a fresh data volume, 1 GiB memory limit, 256 MiB RedDB budget and sync durability. Only one server ran at a time.
* The client used HTTP over isolated loopback with authentication disabled. It inserted and read 200 rows, then warmed each connection with 50 lookups before each workload. The timed phases used 1,000 inserts, 4,800 serial reads, 9,600 concurrent reads and 4,000 mixed requests, in that order. The 144 samples covered 2,793,600 timed requests. Latencies include HTTP, JSON decoding and result checks.
* All 72 clean stops and 72 forced stops (SIGKILL after the last response) passed restart checks for all 1,600 expected key/value pairs. This does not exercise crashes during writes. The small hot dataset leaves large sustained workloads, TLS, replication and other protocols untested.

## Reproduction

Dispatch twice for the same sample count. The selected ref must include the job and a published release matching the version in `package.json`.

```sh
gh workflow run ci.yml -R reddb-io/reddb --ref codex/bench-server-libc -f server_libc=true
```

Each job uploads CPU details, checksums, version and per-sample JSONL. The [combined CSV](samples.csv) records one row per server sample. Group it by `arch`, `run_id`, `replica` and `block`. For each metric use `sqrt(gnu * control)` as the baseline. Report the median of `100 * (musl / baseline - 1)` across the 24 blocks per architecture. Absolute values are separate medians of baseline and musl. Control spread is the median of `100 * (max(gnu, control) / min(gnu, control) - 1)`. The six blocks on each VM share hardware, so also check each VM's median before drawing conclusions.
