# Comparing a reduction against its base

Keep a fixed base commit for the series and record the current integration base for each PR. Check correctness before interpreting timings. A smaller diff alone says little about the size of the running program.

## Before committing

The repository's opt-in `.githooks/pre-commit` runs the function catalog and coercion unit tests when their source files are staged. Keep the metrics checks for their existing paths. To run the catalog checks directly, use the following command.

```sh
cargo test --locked -p reddb-io-types --lib -- function_catalog:: coercion_spine::
```

For the complete types suite use the same test-thread stack as CI. The deeply nested decoder fixture can exhaust the default debug stack on Windows.

```sh
RUST_MIN_STACK=8388608 cargo test --locked -p reddb-io-types
```

## Counting production Rust

Use the same rustfmt toolchain for both revisions. Run from a checkout containing both Git objects. Install the Python dependencies in a virtual environment.

```sh
python -m pip install tree-sitter==0.26.1 tree-sitter-rust==0.24.2
python scripts/bench/production_rust.py "$(git merge-base origin/main HEAD)" HEAD
```

The script formats copies of tracked blobs in a temporary directory. It excludes recognized tests, benchmark and example paths, blank lines and standalone comments. Positive `removed` means a net reduction. The result estimates source size before macro expansion. Generated code, unusual module paths and conditional compilation can affect the count. Review moved code, public APIs and test coverage separately. Keep the raw Git diff visible too.

## Before merging

Run the performance gate on a quiet Linux machine with GNU time and jq.
Automatic quick checks exercise fixtures only.

```sh
make perf-gate
bash scripts/bench/compare-hotpaths.sh "$(git merge-base origin/main HEAD)"
```

The comparison command extracts the trusted base revision to a temporary
directory and uses the candidate's benchmark source in both builds. Review
that file when it changes. After one warm-up per binary, the script alternates
the running order for six pairs. Each run starts a new process. Save
`target/pairs.json` and `target/writes.json` with the two revision IDs.

The write probes cover ON CONFLICT and graph inserts. Each has 24 same-binary
pairs interleaved with 24 base/candidate pairs. Compare median within-pair
percentage changes and the number of slower samples. Both revisions must pass
the performance and space checks.

* Append `--strict-timing` to the comparison command to fail on any adverse paired median and enforce the historical gate's timing threshold.
* CPU seconds sum user and kernel time for the whole benchmark. Peak RSS is measured per process. Indexed HTTP SELECT P95 and P99 use the same 400 requests as P50. Review per-workload throughput and latency independently.
* Repeat noisy runs on a quiet machine before attributing changes. Compare like workloads and retain both results. Passing the relative comparison still requires checking the existing truth suite and release tests.

To rerun two already built benchmarks locally on Linux with GNU time, use the same benchmark source on both sides.

```sh
python3 scripts/bench/compare_hotpaths.py /path/to/base /path/to/candidate --output target/pairs.json --write-controls target/writes.json
```

Before release, run the deployment, recovery and data integrity scenarios appropriate to the affected paths. The paired microbenchmarks do not exercise replica promotion, partitions or failover.
