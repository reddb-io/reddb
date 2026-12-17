# Cluster crash and recovery gate

Run `make test-chaos-membership` for the deterministic tests. They rotate a
network partition between voters and exercise a three-to-four-to-three member
transition with a changing commit watermark. They check election, admission and
drain decisions in process. They do not add or remove live Kubernetes pods.
These tests also run under `make test-chaos-all`.

## Live process failures on K3s

Run this opt-in gate on an isolated Linux Docker host with cgroup v2, Python 3.10+,
a C compiler and a Linux `red` executable for the host architecture. The host needs
room for the K3s container, three data pods with two CPUs and 2 GiB each, and a client.
Preload `rancher/k3s:v1.32.5-k3s1` and `python:3.12-slim-trixie` in Docker.

```sh
python3 scripts/cluster-chaos/run.py /path/to/red /tmp/reddb-crash-001 --rounds 3
```

The default placement uses shared CPUs. To diagnose scheduler effects on an
eight-thread host, use a separate run with `--cpu-pairs 1,5 2,6 3,7` after
checking the host's logical CPU IDs. Each member and its stress workers inherit
the same two-CPU affinity. The CPU quota and pass criteria stay the same.
Record these results separately. The pressure trace includes the number of
cgroup periods throttled during each ten-second interval.

The output directory must be new. The runner creates one **privileged** K3s
container and a private Docker network with unique names. It runs K3s's own
`kubectl` through `docker exec`. It publishes no ports. The data pods use
unauthenticated SQL inside this test namespace and a fresh supervisor secret.
Do not expose them. A single Docker host models process death and durable files
across process restarts. It cannot model power loss or independent disk failures.

## What counts as a pass

1. Check KV, hypertable, document, vector content, graph and time-series values on
   all three nodes, repeat after a multi-node graph insert, then read each local
   copy independently. This separate fixture runs 162 projection and count checks.
2. Each round runs two fresh RF3 databases with 12 ranges, quorum writes and
   1,000 deterministic 100,000-byte text payloads. A partial replay in the first
   batch exercises `ON CONFLICT (id) DO NOTHING`. The client rotates live nodes.
3. Kill a non-leader process, write 90 more rows and restart it. Kill the observed
   leader 400 ms after the restarted member reports ready in the early case and
   2,688 ms in the standard case. Write another 90 rows. A delay over 100 ms
   beyond the scheduled injection invalidates the case.
4. Both survivors must average at least 95% of their CPU quota over ten seconds.
   Each measured interruption must take **under two seconds** from the client's
   kill command to its first nine-row confirmation through a surviving endpoint.
   This excludes endpoint discovery. The client reports HTTP and query errors
   without retrying a failed business request.
5. Check six zero-change replays per case and kill all three processes together.
   Open copies of the killed members' data directories one at a time in standalone
   mode and check every ID and payload. Restart the three original members
   together, wait for agreement on leader, lease, term and placement, then verify
   the same 1,180 rows via each endpoint.

`summary.json` contains each measured delay and the minimum observed CPU among
survivors. `under_2s` counts timings only. Check `passed`, `cleaned` and the exit code
for the full gate. A missed time target leaves subsequent cases enabled and
returns a nonzero status at the end. The JSONL traces record payload hashes,
topology observations, ACKs and integrity checks. Server logs are capped per
process and kept beside the traces.

The runner removes its container, anonymous volumes and network on normal exit,
failure, Ctrl+C or SIGTERM. If the host itself stops abruptly, use the unique
`lab` name recorded in `summary.json` to identify the leftover resources. The
evidence directory stays on the host and contains no database files.

## Live gRPC partition on K3s

Append `--partition` to run one additional case on a fresh database after the
timed rounds. Each pod runs a relay for its RedDB gRPC endpoint in this case.
The relays close existing sessions and reject new connections in both directions
between the leader and each follower. The two followers stay connected. The
split affects only inter-node gRPC. The K3s network, namespace policy, HTTP
queries and test controls stay unchanged. All three processes must stay alive.

Each pod sends the HTTP/2 client preface and an empty SETTINGS frame through
each peer's relay. A link counts as live only after receiving a complete server
SETTINGS frame. The client checks all six directions before isolation, twice
during the split and again after reconnecting.

The majority must agree on a new leader in a higher term and commit nine more
rows. The isolated former leader must lose its lease and explicitly refuse a
distinct batch. A client timeout fails the test. After reconnection, `healed`
records agreement on placement. Each endpoint must immediately return the 18
acknowledged rows. A routed read can succeed while a local copy is still behind.

Before stopping the processes, the client polls `GET /cluster/topology` on all
three nodes. Each range's `local_applied_lsn` is a decimal string, including
`"0"` for a complete empty range. A missing copy, active backfill, incomplete
snapshot or changed placement yields `null`. All 12 ranges must agree on owner
and epoch, and each local LSN must equal the owner's non-null LSN. A failed
query fails the case. The 80-second deadline starts at `healed` and includes
the immediate reads. `catchup_s` measures time to observed parity, with pending
ranges in `catchup` and final watermarks in `caught-up`. Only this case waits
for parity. Disk and restart checks verify all payloads and reject extra keys.
Inspect `partition.jsonl` and the `partition` field in `summary.json`. The case
affects `passed` and leaves `drops` and `under_2s` unchanged.
