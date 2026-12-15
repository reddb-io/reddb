# RedDB performance lab

Compare HTTP cache GETs on a Linux Kubernetes worker, or compare the parser's
native and browser measurements. Each run gets a new output directory. Keep
these directories together outside the checkout. Timing is diagnostic. Only
the offline comparison and lifecycle tests run on pull requests.

## HTTP cache

Use Python 3.10+, kubectl, and gh for GitHub release tags. Choose a **lab**
namespace and an available Linux arm64 or amd64 worker with cgroup v2, at
least three available logical CPUs, and room for a 2-CPU, 512 MiB request.
The pod has a 3-CPU, 1 GiB limit. Its 384 MiB memory-backed emptyDir counts
toward that limit. The node needs image pull access. The pod needs access to
GitHub release assets for any tag supplied. The controller reads the target
node, creates, gets, watches and deletes pods, and uses pods/exec.

From the repository root, set KUBE_CONTEXT, LAB_NAMESPACE and WORKER for the
intended cluster. Start with the smoke test.

```bash
lab() {
  python3 bench/lab/run.py --context "$KUBE_CONTEXT" --namespace "$LAB_NAMESPACE" \
    --node "$WORKER" --base v1.60.3 "$@"
}
lab --candidate v1.60.4 --smoke --out ../lab-results/wire
lab --candidate v1.60.4 --out ../lab-results/run-01
lab --candidate v1.60.4 --control B --out ../lab-results/run-02
```

Either build can be a trusted local **Linux executable for the worker CPU**
instead of a release tag. For example, replace the candidate with
`--candidate ./target/release/red`. The controller streams the file to the
pod and verifies its SHA-256 there. For tags, gh retrieves the digest of the
official binary before the pod downloads it. Only use artifacts you trust.
A and B must implement the cache API and metrics used by the benchmark.

The temporary pod runs as a non-root user with no service account token,
persistent volumes, Service or host mounts. Its init container compiles
the Rust client. Each server listens on a different loopback port and
opens a fresh database. The controller requests deletion on success,
error or interruption after creation, checking the pod UID first.
If the controller is killed or loses connectivity, the pod has a 45-minute
active deadline. Check the generated name printed at creation and remove
that pod if necessary. No other workloads are part of the run.

### Reading the results

- The smoke run checks 3,072 measured replies. Use full runs for comparisons.
  Each full run checks 1,327,104 measured replies across 216 samples.
- A is the baseline, B the candidate. C is a second process running A or,
  with `--control B`, B. Only one process receives test traffic at a time.
  Each tier gets six fresh starts, three blocks per start and all six
  request orders three times at each load. Blocks sharing a process are
  correlated. The median absolute change between identical binaries helps
  judge noise. Repeat on a quiet node before acting on a small difference.
- Traffic uses 32 persistent connections, no pipelining and 64 seeded
  compressible 4 KiB values. L1 repeatedly reads one key. L2 cycles through
  all keys with a one-byte namespace budget and L1 admission disabled at
  insertion. A capacity eviction count in L2 can reveal wasted promotions.
  Each GET checks HTTP 200, Cache-Control, length and the entire JSON payload.
- Each sample starts with 16 warmup GETs per lane. CPU time per GET and
  eviction counts include these warmups. Latencies and throughput exclude
  warmup. A fixed rate of 1,536 GET/s uses 4,096 measured operations.
  Saturation uses 8,192. Check actual throughput and delay99 for missed
  send times. p99 runs from send through validation, planned99 from the
  scheduled time through validation. Both use milliseconds.
- The second table separates client lag and HTTP admission wait. Each HTTP
  mean uses the change in the corresponding histogram sum divided by the
  change in its own count between metrics scrapes. This window includes
  warmup and can include a scrape. Handler duration includes admission.
  Admission is the wait for an execution permit. The delay between getting
  a permit and entering the Tokio blocking worker is not separately exposed.
  These means cannot be subtracted from a client percentile.
- The server gets two CPUs and the generator a third via process affinity.
  They are not exclusive. Anonymous memory and RSS are post-sample Linux
  readings, not allocation counts or high-water marks. The lab measures
  single-server loopback on tmpfs, not storage durability or cluster routing.

Keep run.json (host, release and source hashes), samples.jsonl, summary.json
and report.md. Rebuild an individual report or export the history of all
completed full runs directly under one directory.

```bash
python3 bench/lab/report.py ../lab-results/run-01
python3 bench/lab/report.py --history ../lab-results > ../history.csv
```

Keep nodes, driver hashes, build profiles and machine architectures separate
when comparing history. Never infer Windows scheduling performance from Linux.

### Execution worker sweep

To isolate the effect of HTTP admission on a **single build**, replace
`--candidate` with `--sweep` and omit `--control`.

```bash
lab --sweep --smoke --out ../lab-results/sweep-wire
lab --sweep --out ../lab-results/sweep-01
```

The sweep sets `REDDB_HTTP_EXECUTION_WORKERS` to 2 and 3 on the same two
server CPUs and checks the effective limit before and after every sample.
It uses 1, 2, 4, 8, 16, 32 and 64 simultaneous connections. Each tier
gets four fresh starts per setting. The first two go from low to high
concurrency and the last two reverse it. The two-worker process runs
first on starts one and four. The three-worker process runs first on
starts two and three. The two offered loads alternate order on each restart.

Smoke validates 14,336 replies. Full runs validate 688,128 replies across
224 samples, with 2,048 GETs per sample at 1,536 GET/s and 4,096 at
saturation. Inspect scheduled latency and send lag in `samples.jsonl`
before interpreting the fixed rate, especially with one connection.
The 16 warmup requests per connection run at saturation. With 64 clients,
these account for a third of the fixed-rate HTTP counter window. Use the
timed client percentiles to judge latency at that rate.
The sweep produces `run.json`, `samples.jsonl` and `report.md`. It stays
out of the three-process release comparison history. Check SQL latency
under mixed load separately before changing a production worker limit.

## Native and WASM parser

Use the [browser package](../../packages/browser) development environment
with its installed dependencies, WASI target and Playwright browsers.
Run the existing parser benchmark in each clean checkout on the same host.
Repeat the baseline in the same checkout for an optional control.

```bash
node packages/browser/scripts/bench-rql.mjs --out ../base.json
node packages/browser/scripts/bench-rql.mjs --out ../control.json
# In the candidate checkout
node packages/browser/scripts/bench-rql.mjs --out ../candidate.json
python3 bench/lab/rql.py ../base.json ../candidate.json --control ../control.json \
  --out ../lab-results/parser-01
```

Pass `--check` to all three Node commands for allocation-only checks.
The comparison saves the inputs and writes comparison.csv with absolute
changes in median nanoseconds, allocations, reallocations and requested
bytes for each target, browser, case and stage. Keep the SQL corpus fixed.
The comparator checks metadata, labels and input lengths. It cannot detect
a different SQL string of the same length or changes in host load.

## Offline checks

```bash
python3 -B -m unittest discover -s bench/lab -p test_lab.py -v
```

For cache internals and Redis comparisons see [Blob Cache](../blob-cache).
The existing [performance gate](../../.github/workflows/perf-gate.yml)
covers structural engine invariants separately.
