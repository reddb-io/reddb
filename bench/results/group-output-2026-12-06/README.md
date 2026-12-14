# Direct SQL GROUP BY output

Control `ecf3ff8a2` and candidate `367ef01de` both use the adaptive integer counter. The candidate consumes each group directly into a final record with shared column names.

## Results

The arrows show control → candidate. Allocation counts are rounded to the nearest whole call. All figures are medians from the [raw samples](samples.csv).

| Groups | Peak live heap (MiB) | Allocation calls | Peak RSS (MiB) | SQL p50 (ms) | Latency change |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 0.063 → 0.049 | 543 → 352 | 232.1 → 232.9 | 68.09 → 71.17 | +4.5% |
| 32,768 | 24.346 → 17.221 | 135,615 → 37,312 | 253.9 → 250.2 | 84.67 → 79.45 | -6.2% |
| 524,288 | 386.221 → 272.221 | 2,102,852 → 529,888 | 629.8 → 509.2 | 357.91 → 191.54 | -46.5% |

At 524,288 groups, the additional heap fell by 114 MiB. At 32,768 groups it fell by 7.1 MiB. At 64 groups the saving was roughly 14 KiB and the resident input already occupied about 232 MiB. The allocator counts at this cardinality ranged from 543 to 757 in the control and 351 to 544 in the candidate.

A separate timing check at 64 groups kept both processes resident on the same logical CPU. After one warm-up each, it ran 24 adjacent pairs with alternating execution order. The two medians were 68.56 and 70.71 ms (+3.1%). The candidate was slower in 23 of the 24 pairs, with a median within-pair difference of +2.16 ms. Across the primary matrix, the sampler captured 34–198 RSS readings per query.

## Workload and metrics

The probe calls `RedDBRuntime::execute_query` with the following SQL, from parsing through the fully materialized embedded result.

```sql
SELECT user_id, COUNT(*) FROM events GROUP BY user_id
```

Each process creates an in-memory table with 524,288 rows, loaded by SQL in batches of 256. A fixed shuffle distributes integer keys uniformly. The result cache is disabled. Each call checks the column labels, cardinality, uniqueness of every key and exact per-key count after the measurement window. Network transport and serialization are outside this benchmark.

Three fresh processes per revision and cardinality ran on Windows 11 x64 with an AMD Ryzen 5 3600 and Rust 1.100.1. The driver rotates cardinalities and varies the build order. A fourth pair at 524,288 groups puts the candidate first to check the opposite order. Each query is pinned to logical CPU 4.

- RSS is the median of the first-query working-set peaks. An external sampler requests readings every millisecond and retains samples inside the SQL call. Short peaks between samples can be missed. The resident input table is included. The raw data includes the working set immediately before each query and the number of samples observed.
- Peak heap is the median maximum increase in live bytes requested from Rust's system allocator during the second query. The allocation count includes successful allocations, zeroed allocations and reallocations, including reallocations in place. Deallocations reduce live bytes. Fixture loading and result verification occur outside the window.
- Latency is the median of 21 warmed SQL calls per case (28 at 524,288 groups), seven per process, with allocator counting and RSS sampling disabled.

## Reproduction

Use [the same Rust probe](../../query/group_output_probe.rs) as `src/main.rs` in two standalone Cargo projects. For each project, point the following paths at the corresponding checkout and copy its workspace `Cargo.lock` next to this manifest.

```toml
[package]
name = "group-output-probe"
version = "0.1.0"
edition = "2021"

[dependencies]
reddb_server = { package = "reddb-io-server", path = "/path/to/revision/crates/reddb-server" }
reddb_types = { package = "reddb-io-types", path = "/path/to/revision/crates/reddb-types" }

[profile.release]
panic = "abort"
```

Build both with `cargo build --release` and give [the Python driver](../../query/group_output.py) the two executable paths. It requires Python with `psutil` and a CPU that is available to the process.

```sh
python bench/query/group_output.py /path/to/before /path/to/after samples.csv --cpu 4
```
