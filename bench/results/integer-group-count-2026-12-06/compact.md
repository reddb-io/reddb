# Integer GROUP BY with COUNT(*) through SQL

The compact counter reduced median query latency by 23.7% with 64 groups and 39.0% with 32,768 groups on this host. Both workloads read the same 262,144 rows and returned every group.

| Distinct groups | Rows per group | Baseline p50 | Compact p50 | Latency reduction |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 4,096 | 47.5 ms | 36.2 ms | 23.7% |
| 32,768 | 8 | 97.4 ms | 59.5 ms | 39.0% |

## Measurement

The benchmark opens an embedded RedDB server backed by a temporary database per process and loads the table with SQL inserts in a fixed shuffled order. It disables the result cache and verifies that its hit count stays constant. The timer starts at `RedDBRuntime::execute_query` and stops when the SQL result has been materialized. The caller then checks that every expected key appears exactly once with its expected count. Data loading, validation and network transport are outside the timing interval.

```sql
SELECT few_id, COUNT(*) FROM events GROUP BY few_id;
SELECT many_id, COUNT(*) FROM events GROUP BY many_id;
```

The baseline is `a7ae2bbc8` (benchmark added to `b0e0c288a`). The candidate is `4e21fc697`. Both executables were built with `cargo build --locked --release -p reddb-io-server --bench group_count_sql`, Rust 1.100.1, on Windows 11 x64 with an AMD Ryzen 5 3600. Each process was pinned to logical CPU 4. The four processes ran sequentially in the order shown below, after both builds finished. Each warmed up each query once and then alternated query order for nine measured executions per workload. The headline p50 pools the 18 timed samples per version and group count.

## Raw query latencies

| Run | Distinct groups | Nine samples in execution order (ms) |
| --- | ---: | --- |
| before-1 | 64 | 46.96, 46.90, 47.53, 47.06, 48.60, 47.40, 47.00, 47.57, 47.65 |
| before-1 | 32,768 | 97.13, 96.63, 97.11, 96.63, 97.16, 96.56, 97.37, 96.26, 97.11 |
| after-1 | 64 | 38.55, 43.26, 37.67, 41.34, 35.66, 36.03, 37.55, 36.99, 35.88 |
| after-1 | 32,768 | 60.09, 60.21, 60.86, 60.42, 66.14, 71.11, 58.85, 58.75, 69.65 |
| after-2 | 64 | 36.36, 35.87, 35.63, 35.78, 35.72, 36.29, 36.20, 37.10, 35.86 |
| after-2 | 32,768 | 58.63, 59.31, 58.95, 58.48, 58.47, 59.66, 58.51, 57.91, 59.59 |
| before-2 | 64 | 47.48, 47.65, 47.89, 47.35, 47.73, 47.44, 47.89, 48.40, 47.33 |
| before-2 | 32,768 | 97.50, 100.00, 97.80, 104.60, 109.76, 100.29, 104.45, 99.22, 97.40 |

Run the same workload in each revision with `cargo bench --locked -p reddb-io-server --bench group_count_sql`. The input distribution, SQL and result checks are defined in the [benchmark](../../../crates/reddb-server/benches/group_count_sql.rs).
