# Changelog

## 1.67.0

### Minor Changes

- [#4605](https://github.com/reddb-io/reddb/pull/4605) [`efe4736`](https://github.com/reddb-io/reddb/commit/efe4736c0cd6d51bec31f2262a454fa736f8fc06) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Run `red server --role sensor` for offline capture with bounded local storage, automatic upload and optional relay forwarding. The embedded `Sensor` API supports collecting during uploads and retains the `Leaf` alias. Keep the sensor journal alongside the database and provision the final signer's public key before use.

## 1.66.0

### Minor Changes

- [#4525](https://github.com/reddb-io/reddb/pull/4525) [`d9305eb`](https://github.com/reddb-io/reddb/commit/d9305ebd694d878493670606bc96f75d3a2fea35) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add bounded byte-budgeted multi-range mirror shipper queue, non-adjacent per-range coalescer, deterministic multi-stream router, and dual frame+byte inflight limiter for replication.

- [#4557](https://github.com/reddb-io/reddb/pull/4557) [`a2c7f0c`](https://github.com/reddb-io/reddb/commit/a2c7f0c1010cf55546c25cd22fbfc26ce2bbac3c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add bounded advisory-only cluster gossip self-healing loop over `RedDbSupervisor::ExchangeSignals` for multi-hop topology, catalog version, liveness, load, and health signal propagation.

- [#4546](https://github.com/reddb-io/reddb/pull/4546) [`5baba87`](https://github.com/reddb-io/reddb/commit/5baba87c7b8e1562ee402d4257d4cb7eb59b266a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add opt-in closed-loop autonomous placement reconciler with leader/lease/drain gates and circuit breaker protection.

- [#4520](https://github.com/reddb-io/reddb/pull/4520) [`8ef7562`](https://github.com/reddb-io/reddb/commit/8ef7562ce0136e820200403a72e997a3224ddbf9) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add cluster Hybrid Logical Clock (HLC), distributed transaction and write-intent schemas with BLAKE3-checksummed codecs, replication system collection wire records, and deadlock-free Wait-Die concurrency policy.

- [#4575](https://github.com/reddb-io/reddb/pull/4575) [`a2e898e`](https://github.com/reddb-io/reddb/commit/a2e898e02bd3ddfce891c3a54a4184b715696cfa) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add distributed SQL join engine and pushdown builder (`cluster::distributed_join`) supporting co-located 1-round joins, outer-join-safe broadcast joins with automatic hash-shuffle degradation, deterministic `blake3` hash-shuffle joins, outer-join-safe single-side predicate pushdown, partial `GROUP BY`/`HAVING` aggregation, and bounded Top-N pushdown.

- [#4540](https://github.com/reddb-io/reddb/pull/4540) [`1310d64`](https://github.com/reddb-io/reddb/commit/1310d64e0ec73fba446f5db76c6bc2c30c52bdb3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wire declarative geo-partitioning SQL DDL (`CREATE TABLE ... PARTITION BY LIST/HASH (...) WITH (...)` and `ALTER TABLE ... SET PLACEMENT (...)`) into the live cluster catalog and `PlacementPolicyStore`, advance per-range HLC safe time and attach `min_hlc_ts` to `rbm2.` causal bookmarks on 2PC commits (with multi-range `REPEATABLE READ`/`SERIALIZABLE` reads enabled under `enable_distributed_txn`), and upgrade the mirror shipper `drain_and_merge` path to coalesce non-adjacent multi-range batches in strict per-range FIFO order.

- [#4545](https://github.com/reddb-io/reddb/pull/4545) [`f9a6f93`](https://github.com/reddb-io/reddb/commit/f9a6f93450d68be57330da8e8d8ea231fde5b861) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fail fast when an admitted cluster node loses its lease, bound mirror shipper queues with RAII byte backpressure, and introduce the RangeStoragePort boundary.

- [#4560](https://github.com/reddb-io/reddb/pull/4560) [`e061d4a`](https://github.com/reddb-io/reddb/commit/e061d4ae00cdc1db3529a4425d8cc8acfbacb44b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support `AS OF SYSTEM TIME` follower reads with RQL relative/absolute/`follower_read_timestamp()` syntax, backward-compatible v14 `EntityAux::delete_hlc` encoding, half-open HLC MVCC visibility on non-VCS tables, bounded MVCC follower-read retention floor, mirror logical-apply HLC preservation, and `cluster::follower_read` safe-time eligibility and metrics APIs.

- [#4559](https://github.com/reddb-io/reddb/pull/4559) [`0db20e5`](https://github.com/reddb-io/reddb/commit/0db20e57cc7c336446e81cff2f43e30647a932d5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add cluster-wide HLC-consistent backup, fail-closed inspect, and point-in-time recovery (PITR) restore with HTTP admin/ops endpoints (`POST /cluster/backup`, `POST /cluster/restore`, `GET /cluster/backup/inspect`).

- [#4573](https://github.com/reddb-io/reddb/pull/4573) [`fc6371c`](https://github.com/reddb-io/reddb/commit/fc6371c8b52f3830dc63c9ae56e29b71eb935683) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add pure zero-IO per-range Multi-Raft consensus state machine in reddb-topology, deterministic SimRangeStoragePort in reddb-server, and expand reddb-cluster-sim deterministic simulation coverage from 600 to 1,400+ seeds across gossip anti-entropy, follower reads, voter joint quorum, regional failover, topology splits/moves, placement reconciler, and Multi-Raft range groups.

- [#4574](https://github.com/reddb-io/reddb/pull/4574) [`b64e6f4`](https://github.com/reddb-io/reddb/commit/b64e6f47ca1c0a97f2dfed67ea0f38d0cf8c8998) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add Google F1 online schema change state machine (`reddb_topology::online_schema`), cluster coordinator and resumable chunked backfill manager (`reddb_server::cluster::online_schema_change`), and non-blocking `IndexLifecycleState` (`DeleteOnly` / `WriteOnly` / `Public`) visibility gating and idempotent backfill support in `IndexStore`.

- [#4548](https://github.com/reddb-io/reddb/pull/4548) [`1e44d63`](https://github.com/reddb-io/reddb/commit/1e44d63df9dea26c6648dffa8ca2d87878e22b3d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add Parallel Commits 1-RTT staging path and crash-safe staging recovery to the distributed 2PC coordinator.

- [#4535](https://github.com/reddb-io/reddb/pull/4535) [`403431a`](https://github.com/reddb-io/reddb/commit/403431a5ed7d8da3effbcc53787bc9f39628fef1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wire real placement policies, observed peer disk volumes, range size estimates, and move/abort cooldown history into the live placement advisor, and add cluster placement policy CRUD (`GET`/`PUT /cluster/placement/policy`) and guarded advice apply (`POST /cluster/placement/advice/apply`) admin HTTP APIs.

- [#4558](https://github.com/reddb-io/reddb/pull/4558) [`a6c9971`](https://github.com/reddb-io/reddb/commit/a6c9971f09b5d65d351921675389cd341d367a3f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add PGWire v3 listener (`--pg-bind` / `REDDB_PG_BIND_ADDR`), extended query support, sticky multi-range transaction routing, disconnect rollback cleanup, and Prometheus metrics to `--role router` (`StatelessRouterNode`).

- [#4519](https://github.com/reddb-io/reddb/pull/4519) [`cfb8b6d`](https://github.com/reddb-io/reddb/commit/cfb8b6d8ad616496b3533cbcd4edd779e5065030) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add token-bucket bandwidth throttling for cluster snapshot streaming and apply, configurable snapshot apply concurrency, and core cluster Prometheus metrics.

- [#4549](https://github.com/reddb-io/reddb/pull/4549) [`2cf5cc7`](https://github.com/reddb-io/reddb/commit/2cf5cc74f4749db4df4846fbd33f283e6c7f0b07) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add WatchTopology gRPC delta streaming service, 1-hop LIST partition routing, and automatic MOVED owner-hint retries in the stateless router.

- [#4579](https://github.com/reddb-io/reddb/pull/4579) [`b3ddc70`](https://github.com/reddb-io/reddb/commit/b3ddc7086b5e98f791f0eafde1815bdadeb26d50) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wire the distributed SQL join engine (co-located, broadcast, hash-shuffle with predicate, partial aggregate, and Top-N pushdowns) and Google F1 online schema change coordinator (with HTTP management routes and Prometheus metrics) into `LiveClusterCoordinator` and stateless routers.

- [#4555](https://github.com/reddb-io/reddb/pull/4555) [`e6b3346`](https://github.com/reddb-io/reddb/commit/e6b3346166b78e1d24820314ad6b58b3628c77f3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wire `TopologyBroadcaster` and `GrpcTopologyService` end-to-end into `LiveClusterCoordinator` and `RedDBGrpcServer`, fix `StatelessRouterNode` streaming mirror-telemetry refresh and 1-hop `LIST` partition column routing, spawn the opt-in autonomous placement reconciler background loop with `GET /cluster/placement/reconciler`, and export parallel-commit, mirror-backpressure, and reconciler Prometheus metrics.

- [#4565](https://github.com/reddb-io/reddb/pull/4565) [`4e781f0`](https://github.com/reddb-io/reddb/commit/4e781f0afa689a4809fd9c375a66b88cb2be3ce5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wire Wave C cluster features end-to-end: automatic router and hot-mirror `AS OF SYSTEM TIME` follower read execution via HLC safe time, live `LiveClusterCoordinator` advisory gossip loop with `GET /cluster/gossip`, and Prometheus metrics for follower reads, gossip, and cluster backups/restores.

- [#4536](https://github.com/reddb-io/reddb/pull/4536) [`f9122ed`](https://github.com/reddb-io/reddb/commit/f9122ed21f2d7176263799be79934604dbf1a46d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add the distributed 2PC transaction coordinator (`DistTxnCoordinator`), deterministic multi-range write transaction planner, explicit multi-range `BEGIN ... COMMIT` routing gated by `REDDB_CLUSTER_DISTRIBUTED_TXN`, crash-recovery change-record rehydration, and background/on-demand in-doubt intent resolver.

- [#4528](https://github.com/reddb-io/reddb/pull/4528) [`b48045b`](https://github.com/reddb-io/reddb/commit/b48045b51185e8cc551121494d57e0fbace3b672) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add the isolated `RedDbDistTxn` gRPC service (`PrepareRange`, `CommitRange`, `AbortRange`, `QueryTxnStatus`, `HeartbeatTxn`), HLC-propagating peer RPC client, and durable 2PC participant intent and anchor-record engine with epoch fencing, Wait-Die conflict detection, and idempotent commit/abort semantics.

- [#4533](https://github.com/reddb-io/reddb/pull/4533) [`2834bd2`](https://github.com/reddb-io/reddb/commit/2834bd26289e6b09c12299afe0164a584d39dfd3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add backward-compatible `EntityAux::commit_hlc` encoding, HLC snapshot visibility with bounded clock-skew uncertainty windows, causal bookmark `min_hlc_ts` propagation, and cluster `HlcSafeTimeTracker` read-after-write waiting.

- [#4591](https://github.com/reddb-io/reddb/pull/4591) [`f608c7b`](https://github.com/reddb-io/reddb/commit/f608c7be3c58c8f4a967164ceba87db5202e3519) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wire Block 3 cluster features end-to-end across `LiveClusterCoordinator`, gRPC, HTTP routes, `StatelessRouterNode`, and Prometheus metrics: per-range Multi-Raft runtime engine and `GrpcMultiRaftService`, cluster-wide HLC-ordered changefeeds with resolved-timestamp watermarks, online range merges with protocol version v4 capability gates, and multi-node E2E verification.

- [#4589](https://github.com/reddb-io/reddb/pull/4589) [`436e647`](https://github.com/reddb-io/reddb/commit/436e64727564a274dfbf49efa74d773197f12a4e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add multi-way distributed SQL joins (up to 8 tables), distributed EXPLAIN / EXPLAIN ANALYZE planning for clustered queries (point ops, follower reads, partition-pruned scatter, and joins), and bounded parallel scatter-gather fan-out with overlapped local/remote execution.

- [#4586](https://github.com/reddb-io/reddb/pull/4586) [`7b8bf90`](https://github.com/reddb-io/reddb/commit/7b8bf90f84571e674fd2b00f5b2a2a77baa19209) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add cluster-wide HLC-ordered changefeeds (`ClusterChangefeedManager`) and pure zero-IO resolved timestamp tracker (`reddb_topology::changefeed`) with range split/merge cursor reconciliation, poll/NDJSON/webhook sinks, and wire RPC codecs.

- [#4588](https://github.com/reddb-io/reddb/pull/4588) [`1927865`](https://github.com/reddb-io/reddb/commit/1927865ed687e449187cc849a0f65e266646054a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add per-range Multi-Raft runtime engine (`MultiRaftEngine`, crash-safe `FsRangeRaftStore`, coalesced per-peer `GrpcMultiRaftTransport` and `InMemoryMultiRaftTransport`) and dedicated `RedDbMultiRaft` gRPC service (`GrpcMultiRaftService`).

- [#4587](https://github.com/reddb-io/reddb/pull/4587) [`c44f180`](https://github.com/reddb-io/reddb/commit/c44f1801beb0fea320e933614e506fc252e8d48d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add pure cluster protocol version negotiation (`v1`–`v4`) with capability gating and `N-1` rolling-upgrade validation, contiguous range merging with a hysteresis-guarded auto-split/merge planner, and Wave C–F Helm/Grafana upgrades (fixed PromQL metrics, new cluster/router panels and PrometheusRule alerts, router PGWire support, and distributed-txn/gossip/autonomous-placement values).

- [#4527](https://github.com/reddb-io/reddb/pull/4527) [`fb506b8`](https://github.com/reddb-io/reddb/commit/fb506b8420fce0bbd2b19250a25f058778ed5832) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add declarative geo-partitioning SQL DDL (`CREATE TABLE ... WITH (PRIMARY_REGION, REGIONS, OWNER_REGIONS, REPLICA_REGIONS, SURVIVE, MIN_REPLICAS, MIN_REGIONS, COLOCATE_WITH, LOCALITY, SPREAD_KEY)`, inline `PARTITION BY LIST (...)` partition definitions, `PARTITION BY HASH (...) PARTITIONS N`, and `ALTER TABLE ... [PARTITION <name>] SET PLACEMENT (...)`) with validated cluster placement policy translation.

- [#4524](https://github.com/reddb-io/reddb/pull/4524) [`e33b007`](https://github.com/reddb-io/reddb/commit/e33b00758cbbae3b57fdf26d274e045ba9f221c5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add production Helm chart operability features: optional cluster witness tier StatefulSet (`cluster.witness.*`) with automatic `|witness` peer/voter wiring and NetworkPolicy isolation, router region affinity (`router.region`) and gRPC TLS mounts/metrics scraping, `PrometheusRule` alerting rules (`monitoring.prometheusRule.*`), and Grafana cluster overview dashboard ConfigMap (`monitoring.grafanaDashboard.*`).

- [#4526](https://github.com/reddb-io/reddb/pull/4526) [`320f753`](https://github.com/reddb-io/reddb/commit/320f7539b117286162a86b2d6e85373689468831) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add live SIGHUP TLS/mTLS certificate reload (`ReloadableCertResolver`, `ReloadableGrpcClientTls`, and global `TlsReloadRegistry`), outbound gRPC client mTLS configuration builder, and fail-closed X.509 cluster peer identity binding (`ClusterPeerIdentityPolicy` / `verify_peer_cert_matches_node_id`).

- [#4541](https://github.com/reddb-io/reddb/pull/4541) [`94e3e86`](https://github.com/reddb-io/reddb/commit/94e3e86b33f799b65b390afcbf1e4c00c995df25) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add support for partial indexes (`CREATE [UNIQUE] INDEX ... WHERE <predicate>`), including `ON CONFLICT (...) WHERE` inference, deterministic predicate validation, RBAC/masking enforcement on predicate columns, zero-heap-fetch partial covering B-tree scans, and full MVCC/checkpoint/reopen maintenance with zero `.rdb` format changes.

- [#4542](https://github.com/reddb-io/reddb/pull/4542) [`3a88c92`](https://github.com/reddb-io/reddb/commit/3a88c92604ff097ee22d5597c24222c93c82bef3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Persist the full-text `ContextIndex` inverted index on disk as a paged secondary B-tree (`\0reddb/fts-tokens-v1`) merged with a lightweight in-memory delta overlay so cold `SEARCH TEXT` executes directly from disk in milliseconds without scanning the table, with zero `.rdb` format version changes and full MVCC/RLS/masking/WAL-replay parity.

- [#4534](https://github.com/reddb-io/reddb/pull/4534) [`bd48d50`](https://github.com/reddb-io/reddb/commit/bd48d5010f8973635a285dd91f81023f9f3f28da) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add outbound gRPC mTLS with SIGHUP certificate reload and peer channel eviction to the stateless router, enforce mTLS peer certificate identity binding on `RedDbDistTxn` RPCs, and add ADR 0089 Step 4 mTLS rotation and rolling-upgrade chaos scenarios.

- [#4522](https://github.com/reddb-io/reddb/pull/4522) [`55f6d1c`](https://github.com/reddb-io/reddb/commit/55f6d1c79925b788c0f30f8ffd050715d2cc3cc7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add locality-aware mirror ranking (`REDDB_ROUTER_REGION`), causal `rbm2` bookmark and query header forwarding parity, ordered and list-partitioned SQL key routing, Prometheus `GET /metrics` exposition, and structured `x-reddb-inventory` mismatch diagnostics to the stateless cluster router.

### Patch Changes

- [#4547](https://github.com/reddb-io/reddb/pull/4547) [`6e1313b`](https://github.com/reddb-io/reddb/commit/6e1313baf88cf6e88b8418b6c7650f632c969c53) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add deterministic simulation testing (DST) crate reddb-cluster-sim for HLC clock-skew, 2PC crash recovery, SIGSTOP lease fencing, and geo-placement invariants.

- [#4552](https://github.com/reddb-io/reddb/pull/4552) [`5c128d8`](https://github.com/reddb-io/reddb/commit/5c128d850c53df6e7a994abc9e4885b54d640b8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Extract pure, zero-IO cluster topology, membership, range ownership, failure-domain, partitioning, routing, and placement domain modules into the standalone `reddb-io-topology` workspace crate while preserving all `reddb_server::cluster::*` re-exports.

- [#4570](https://github.com/reddb-io/reddb/pull/4570) [`ef92f56`](https://github.com/reddb-io/reddb/commit/ef92f56da14bcd9c86613e192f3001cdeead1c29) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Prefer local-region and supervisor-leader peers in stateless router topology watches and percent-decode `backup_dir` on cluster backup inspect endpoints.

- [#4572](https://github.com/reddb-io/reddb/pull/4572) [`cf2759e`](https://github.com/reddb-io/reddb/commit/cf2759e8538355007c5c2dd1b0da4093dd2a6137) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Split `crates/reddb-server/src/cluster/live_coordinator.rs` into cohesive production and unit-test sibling submodules under `crates/reddb-server/src/cluster/live_coordinator/` with zero behavior or API changes.

- [#4530](https://github.com/reddb-io/reddb/pull/4530) [`c54ce9a`](https://github.com/reddb-io/reddb/commit/c54ce9aac8741f67c90bb916a269f931ba37756b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up cold database `open()` by skipping unused B-tree descents on `CatalogResume` (including lazy `BackingRead.max_entity_id`), demand-zeroing `PageCache` shard metadata via `TAG_EMPTY = 0` (`page_id + 1` tags), and skipping open-time `fsync` and redundant WAL scans on clean empty WAL files while preserving crash-recovery durability on first subsequent commit.

- [#4543](https://github.com/reddb-io/reddb/pull/4543) [`024d64a`](https://github.com/reddb-io/reddb/commit/024d64ab5e30293c21f13a53a0551841ddd98183) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate redundant boot superblock reads, file format probes, hardware envelope detections, `red.config` full scans, and eager B-tree proof-state allocations on cold `open()`, and defer background index/count worker wakeup past initial startup.

- [#4537](https://github.com/reddb-io/reddb/pull/4537) [`2e8bb65`](https://github.com/reddb-io/reddb/commit/2e8bb65c13f549b96fc86f89d258ce1129c25983) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support bounded multi-probe `IN (...)` and same-column equality `OR` predicates (up to 64 probes) in `covering_btree_scan` (including K-way merge for trailing `ORDER BY`) and multi-prefix `OrderedEnd`.

- [#4602](https://github.com/reddb-io/reddb/pull/4602) [`8c30ff8`](https://github.com/reddb-io/reddb/commit/8c30ff8c50fb2d2f05fefef0d83a65f0ffec7a02) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add signed upload receipts for small offline sensors connecting directly or through relays. Replicated receivers require distinct durable copies. Upgrade the cloud pair before updating gateways, which now retain samples until two cloud copies are confirmed.

- [#4571](https://github.com/reddb-io/reddb/pull/4571) [`2081e57`](https://github.com/reddb-io/reddb/commit/2081e57ad2571389e1e69ccbc5c321718f9041db) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate the global audit-sink thread leak, lazily start audit and deferred count-projection workers, merge embedded retention sweeping into the maintenance loop, consolidate fresh single-file database bootstrap into one metadata publication, and raise small-batch Rayon thresholds so embedded open/close stays fast and thread-clean.

- [#4581](https://github.com/reddb-io/reddb/pull/4581) [`23402b9`](https://github.com/reddb-io/reddb/commit/23402b91a2278a094e161c44d8defec4e79e67e4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up embedded Node.js ordered range scans, point lookups, inside-transaction reads, and in-memory DML via batched resident segment visitation, shard-grouped and B-tree leaf range lookups, atomic segment mutation epochs, in-memory update WAL bypass, and a shared packed TypedArray N-API scratch buffer with cached JS row unpackers and automatic fallbacks.

- [#4564](https://github.com/reddb-io/reddb/pull/4564) [`83b90c3`](https://github.com/reddb-io/reddb/commit/83b90c31b145254dea13d0e6ac749a9892588621) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Route native Node `runManySync` prepared inserts directly through the columnar batch path with rollback on secondary-index errors, and reduce per-row allocations on prepared point lookups and short ordered pages while preserving MVCC, durability, and policy guards.

- [#4566](https://github.com/reddb-io/reddb/pull/4566) [`de3dd17`](https://github.com/reddb-io/reddb/commit/de3dd17d73093e3514a5349065c37c55956f6768) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add a default-enabled `server` feature to `reddb-io-server` so embedded native builds (`drivers/node`) compile directly against the core storage and query engine without server transports, cluster coordination, gRPC/HTTP/TLS stacks, or CLI layers, shrinking the release Node addon binary and dependency graph.

- [#4550](https://github.com/reddb-io/reddb/pull/4550) [`a125f50`](https://github.com/reddb-io/reddb/commit/a125f50845650ce0dd3e9c05cf9833da17a5a037) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Read small ordered integer pages through eligible indexes and reduce in-memory result cache bookkeeping. The native Node driver reuses prepared point reads in eligible SQL transactions, shares background maintenance, and reports checkpoint errors on close.

- [#4556](https://github.com/reddb-io/reddb/pull/4556) [`af5eff8`](https://github.com/reddb-io/reddb/commit/af5eff87094ef62840b1fe2252d5e232c4a9286f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add atomic `runManySync(rows)` for prepared writes in the native Node driver. Reduce work for unique-key reads and short ordered pages, and lower initial memory use for automatically sized embedded databases on Linux.

- [#4592](https://github.com/reddb-io/reddb/pull/4592) [`f05b841`](https://github.com/reddb-io/reddb/commit/f05b84123d6f7c0619bb313e4b9d656567b99a74) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Modularize `reddb-io-server` feature boundaries so embedded consumers (`drivers/node`, `reddb-io-ffi`, and `reddb-io-client` with `embedded`) compile without `cluster`, `reddb-io-topology`, `ec`, `edge_sync`, `backup_bootstrap`, server-only `presentation`/`replication` modules, `ai`, or outbound TLS/HTTP stacks (`ureq`, `rustls`, `ring`, `http`, `prost`, `snap`, `flate2`, `tracing-subscriber`, heavy `tokio` features).

- [#4598](https://github.com/reddb-io/reddb/pull/4598) [`d03d6e9`](https://github.com/reddb-io/reddb/commit/d03d6e93357643090b045c779de2ec170ada5204) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add optional `url-parse` / `async-io` features on `reddb-io-wire` and optional `geo-h3` / `signed-writes` features on `reddb-io-server` (enabled by default under `server`), and gate server-only modules so embedded builds (`drivers/node`, `reddb-io-ffi`, `reddb-io-client --features embedded`) drop `geo`/`h3o`, `ed25519-dalek`, `url`/`idna`/`icu_*`, and `tokio/io-util`.

- [#4583](https://github.com/reddb-io/reddb/pull/4583) [`6bfe566`](https://github.com/reddb-io/reddb/commit/6bfe566a4fb2fb62a68890ef570dcfca89e3d3df) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add a fast ungrouped scalar numeric aggregate path (`COUNT(*)`, `SUM`, `AVG`) over resident and backed table segments, optimize `try_scan_projected_for_group_agg` to scan resident overlay segments in a single linear pass, and add fast MVCC/moderation visibility and single-flat-segment parallelism in `scan_fold_with_workers`.

- [#4590](https://github.com/reddb-io/reddb/pull/4590) [`d1bf03b`](https://github.com/reddb-io/reddb/commit/d1bf03b35acaa120bfb6b532adfe56188543874b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add 300-seed deterministic simulation testing (DST) suites in `reddb-cluster-sim` for cluster-wide HLC changefeeds (asymmetric partitions, online range splits, leader crash rehydration, pause/resume/cancel, and resolved-timestamp safety), mixed-version protocol rolling upgrades (`v3 -> v4`) and capability gating, and chaotic auto-split/merge keyspace tiling and hysteresis.

- [#4596](https://github.com/reddb-io/reddb/pull/4596) [`a3e80d3`](https://github.com/reddb-io/reddb/commit/a3e80d3e0a90fc5a545e76a06e7afa38a257a678) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Prevent a managed cluster member returning with an empty disk from serving its former ranges before a surviving replica takes ownership. Queries can temporarily wait or fail during recovery.

  Keep the supervisor's lease status and voting checks aligned with the primary's write gate during the final fraction of a millisecond before expiry.

- [#4584](https://github.com/reddb-io/reddb/pull/4584) [`35b878a`](https://github.com/reddb-io/reddb/commit/35b878ab2292b12df2a8d561d221e4f36c900b92) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Serialize `OnlineSchemaChangeManager` control-plane mutations (`submit_job`, `request_cancel`, `step_once`) with a dedicated driver lock and prevent stale catalog events from resurrecting terminal or cancelling schema change jobs.

- [#4599](https://github.com/reddb-io/reddb/pull/4599) [`896a8fc`](https://github.com/reddb-io/reddb/commit/896a8fc70382d5d3c55bb585ccb92a557767e1e4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - HTTP queries now return 503 `range_unavailable` when a peer lacks the requested range and rejects the forwarded query before execution. The Rust cluster client retries this response only for explicitly idempotent requests. If another part of a batch may have executed, the server reports an uncertain outcome with HTTP 504.

- [#4529](https://github.com/reddb-io/reddb/pull/4529) [`ec2cdd7`](https://github.com/reddb-io/reddb/commit/ec2cdd7394d3b77b7984ad7e1653ef59e7aa4b9f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up cold `ContextIndex` hydration for `SEARCH TEXT` by honoring declared `context_index_fields`, lazily building `field_values` only when field search is used, and parallelizing entity tokenization with Rayon.

- [#4597](https://github.com/reddb-io/reddb/pull/4597) [`c72052a`](https://github.com/reddb-io/reddb/commit/c72052a8af095b65bd5f10ec765fd47b766dbc09) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix Helm validation of explicit cluster failure domains so valid zone and disk layouts render and insufficient spread reports the required number of distinct domains.

- [#4516](https://github.com/reddb-io/reddb/pull/4516) [`05a6a1c`](https://github.com/reddb-io/reddb/commit/05a6a1c41164afc86d955608063d7c6c591b2e43) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep supervisor heartbeats and vote requests responsive when snapshots or replication occupy all shared blocking workers.

- [#4531](https://github.com/reddb-io/reddb/pull/4531) [`6e69eda`](https://github.com/reddb-io/reddb/commit/6e69eda12e310abce9d0bf79c909024e8ccfc6c2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add `NativeStatement` with `better-sqlite3`-style `all`/`get`/`run`/`raw` sync & async methods, `db.transactionSync(fn)`, full TypeScript declarations (`querySync`, `executeSync`, `prepare`, `PreparedStatement`, `transactionSync`), zero-clone prepared execution (`Arc<PreparedStatement>` and `execute_prepared_direct`), fast prepared `UPDATE` / range-limit wiring, and selective `opt-level = 3` for hot Node addon decode crates.

- [#4593](https://github.com/reddb-io/reddb/pull/4593) [`1cb4743`](https://github.com/reddb-io/reddb/commit/1cb4743c2aeedf440576dc92daf596d9b1f15293) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Restructure the PostgreSQL wire server (`wire/postgres/server`) into modular transport, dispatch, encoding, extended-protocol, rewrite, and sqlstate units with zero-copy reusable I/O buffers, direct wire frame encoding, lock-free session/cancel tracking, fast SQL/metadata dispatch guards, and a streamlined autocommit `execute_query_under_commit_policy` path.

- [#4603](https://github.com/reddb-io/reddb/pull/4603) [`7c170f5`](https://github.com/reddb-io/reddb/commit/7c170f5b81190e168bcf4b1bd6d05c5c013023f1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Optimize primary bulk INSERT and strict synchronous replica apply throughput by preframing primary bulk WAL actions outside `vault_publication_lock`, inserting B-Tree slices and outbox entities without redundant cloning or deserialization, releasing pending outbox LSNs before retired-outbox cleanup, eliminating redundant per-wave pager flushes in replica Stage-2 control commits, keeping concurrent bulk batches flat with parallel mixed-segment scans, and adding a zero-allocation direct columnar normalization fast path.

- [#4532](https://github.com/reddb-io/reddb/pull/4532) [`95e12ba`](https://github.com/reddb-io/reddb/commit/95e12ba2d6bd945f0ba6dce0484afe5f0557aa6e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Unlock `covering_btree_scan`, covering B-tree aggregates, and `execute_fast_point_lookup_core` (plus fast int-IN and range-limit lookups) for `BEGIN READ ONLY` and non-dirtying `SnapshotIsolation`/`ReadCommitted` transactions using per-table MVCC proofs while keeping `BEGIN READ ONLY` out of global active-writer atomics and preserving full Snapshot Isolation and Serializable (SSI) guarantees.

- [#4551](https://github.com/reddb-io/reddb/pull/4551) [`62cf5fb`](https://github.com/reddb-io/reddb/commit/62cf5fbf17950a2f85e941f54a8f2487715a8995) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce copying when publishing inserted rows and applying indexed batches on replicas.

- [#4523](https://github.com/reddb-io/reddb/pull/4523) [`03040e8`](https://github.com/reddb-io/reddb/commit/03040e82de2e38d2e001e344622bfcc1bbaddfa1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Pool thread-local Zstd decompressors and remove double-copy text decoding, enable projected column decode on unfiltered scans and streaming Top-K, and emit shared-schema columnar records from batch runtime projections.

- [#4544](https://github.com/reddb-io/reddb/pull/4544) [`99d062b`](https://github.com/reddb-io/reddb/commit/99d062b0464320e367d232d0669e5516b667afdd) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up serial numeric aggregations grouped by text on tables with an elastic SQL projection.

- [#4518](https://github.com/reddb-io/reddb/pull/4518) [`f62e619`](https://github.com/reddb-io/reddb/commit/f62e619e67a2d5a4a5affa9c5e724f4b1c3f1bae) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Run session cleanup, disk monitoring, and configuration watching on the server's existing Tokio runtime. Failed startup and server shutdown no longer leave those workers running.

- [#4517](https://github.com/reddb-io/reddb/pull/4517) [`d6c5998`](https://github.com/reddb-io/reddb/commit/d6c5998678689a2c5200f18955b863f91182250c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Share CPU capacity across concurrent analytical scans and keep reserved slots available for latency-sensitive requests.

- [#4513](https://github.com/reddb-io/reddb/pull/4513) [`8c54b38`](https://github.com/reddb-io/reddb/commit/8c54b38b23974d0be857e4013e64dffdb4d454bc) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Share PostgreSQL type identifiers and text encoding through the RedDB wire crate while preserving the server’s existing API and wire format.

- [#4568](https://github.com/reddb-io/reddb/pull/4568) [`2b64d8a`](https://github.com/reddb-io/reddb/commit/2b64d8ac343071f1a07f92a737cee21243542d5b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate redundant entity serialization, WAL framing clones, double outbox compression, and replica insert re-serialization on strict synchronous replication bulk inserts.

- [#4563](https://github.com/reddb-io/reddb/pull/4563) [`7204615`](https://github.com/reddb-io/reddb/commit/7204615390c447f5f8e3f2108c75c6ad4123cd84) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up strict-mode primary point updates and unconstrained bulk inserts, project indexed columns on replica batch apply, and reduce primary projection sync contention.

- [#4515](https://github.com/reddb-io/reddb/pull/4515) [`416825f`](https://github.com/reddb-io/reddb/commit/416825f70ce0c5b5585e734b859d71fc67599f23) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Share bulk node and edge creation across HTTP, gRPC, RedWire and stdio. HTTP now processes graph items directly from the decoded request and returns the same per-item results.

- [#4553](https://github.com/reddb-io/reddb/pull/4553) [`57dd03c`](https://github.com/reddb-io/reddb/commit/57dd03c82d837c98e74b2ef8fdd03083f69bc412) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Build Windows and macOS `red` server release binaries with the hybrid `release-pgo` profile (`opt-level = "s"` + hot crates at `opt-level = 3`, fat LTO, `codegen-units = 1`, `strip = "symbols"`), expose `config.startupPolicy` (`adaptive`|`eager`|`lazy`) in the Helm chart mapped to `REDDB_STARTUP_POLICY`, and keep `charts/reddb/Chart.yaml` `artifacthub.io/images` synced with `appVersion`.

## 1.65.0

### Minor Changes

- [#4504](https://github.com/reddb-io/reddb/pull/4504) [`0563aae`](https://github.com/reddb-io/reddb/commit/0563aaed804ca6a1a8b147c4e24df3b7600f2083) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Start optional server resources on demand by default. Use `--startup-policy` or the startup section in the configuration file to control which resources are prepared before the first request.

### Patch Changes

- [#4512](https://github.com/reddb-io/reddb/pull/4512) [`36fd0c9`](https://github.com/reddb-io/reddb/commit/36fd0c930e8e7a3ade7556b2c29ba927f9dfa188) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Remove duplicate `aws-lc-rs`/`jsonwebtoken` and `reqwest` dependency stacks from default `red` builds by verifying browser HS256 JWTs with RedDB's existing `hmac`/`sha2` primitives and backing `reddb-client`'s HTTP transport with `ureq` + `rustls`.

- [#4508](https://github.com/reddb-io/reddb/pull/4508) [`90fa13f`](https://github.com/reddb-io/reddb/commit/90fa13f9435dc753fd986f0b8168e57b3461266c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - De-monomorphize PostgreSQL and RedWire stream handlers over concrete stream enums and deduplicate stability-irrelevant slice sorts in `reddb-io-server` to reduce compiled binary size.

- [#4507](https://github.com/reddb-io/reddb/pull/4507) [`cec5f4d`](https://github.com/reddb-io/reddb/commit/cec5f4d041e20acc4e116f9e46e40420f001f9bd) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Exclude disk-full cluster members from new range ownership and automatic rebalance, refresh peer health during leader reconciliation, and automatically shed ranges owned by disk-pressured members onto healthy caught-up hot mirrors.

- [#4509](https://github.com/reddb-io/reddb/pull/4509) [`9f809fd`](https://github.com/reddb-io/reddb/commit/9f809fd4348da3bcacd4233418275066ddfa3682) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce `red` binary size by type-erasing closure generics inside storage scan loops while keeping existing APIs and runtime behavior unchanged.

- [#4505](https://github.com/reddb-io/reddb/pull/4505) [`e83f7ec`](https://github.com/reddb-io/reddb/commit/e83f7ec08c129a31c6706ceacb3dbb572699eeea) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Shrink distributed `red` release binaries by switching `[profile.release-pgo]` to base `opt-level = "s"` while keeping `opt-level = 3` on hot storage, query execution, parsing, hashing, and compression crates.

- [#4510](https://github.com/reddb-io/reddb/pull/4510) [`6ab31cb`](https://github.com/reddb-io/reddb/commit/6ab31cb3abf871ac13b8eecfbf5dfb9da47bb7f9) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce stalls during replicated writes by saving replica progress in a single durable WAL transaction on strict primaries.

- [#4503](https://github.com/reddb-io/reddb/pull/4503) [`740ed06`](https://github.com/reddb-io/reddb/commit/740ed06141ce834476924cdbde8f321b7819923d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Let concurrent table inserts on a replication primary share a disk flush in strict mode. Each insert still waits for its own WAL records to be durable before publication.

- [#4506](https://github.com/reddb-io/reddb/pull/4506) [`43d3585`](https://github.com/reddb-io/reddb/commit/43d35856d130752a471e583ebc369b09b78dca52) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow `--role router` stateless cluster routers to auto-discover managed-cluster `x-reddb-inventory` via the shared supervisor secret when `REDDB_CLUSTER_INVENTORY_ID` is unset, and include standard `result.records` alongside `rows` on router `POST /query` responses.

## 1.64.4

### Patch Changes

- [#4498](https://github.com/reddb-io/reddb/pull/4498) [`5b24d56`](https://github.com/reddb-io/reddb/commit/5b24d56662839cb9b172e82aed0191854c073558) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up replica catch-up by batching fresh inserts and index updates for the same table. If recording replica progress fails during an update-only batch, restore the previous row version so the batch can be retried.

- [#4495](https://github.com/reddb-io/reddb/pull/4495) [`1642da5`](https://github.com/reddb-io/reddb/commit/1642da5efa7c28ec69d8c7274fd95b3fead0539b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Activate the 2-stage WAL-first replica replication fast path under default primary-replica `RangeAuthority`, upgrade `ReplicaStageWal` (`wal_stage.bin`) to probed sector-aligned `O_DIRECT | O_DSYNC` with CRC-protected `RRW0` padding frames and 4 MiB chunked preallocation, and remove the unconditional 3 ms Stage-2 coalesce delay in `PipelinedReplicaApplier` so synchronous (`ack_n=1`) throughput scales 1.4x-2.5x while preserving sub-millisecond replica visibility lag.

## 1.64.3

### Patch Changes

- [#4488](https://github.com/reddb-io/reddb/pull/4488) [`3dcf30d`](https://github.com/reddb-io/reddb/commit/3dcf30d4fbd9c81a9455aab1adf0a8b54ddd0479) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accelerate Durable Streams and WAL durability on Linux (`ext4`/`xfs`) with 4 KiB fresh-sector `O_DIRECT | O_DSYNC` V4 WAL waves, immediate OS page-cache WAL writes with off-lock background `fdatasync` for `REDDB_DURABILITY=everysec` (preserving committed events across `SIGKILL`), and bounded cold-segment `SegmentArena` residency with lean stream indexing.

- [#4483](https://github.com/reddb-io/reddb/pull/4483) [`84c1009`](https://github.com/reddb-io/reddb/commit/84c100950185065d80f3c5b5641fdc73012c20c1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - When reopening a hypertable with historical chunks, RedDB can rebuild time bounds for the rows on disk before accepting queries, even if the chunks are still in row storage. This can add startup time and keeps the first filtered query from spending its deadline scanning the entire history. Queries still include any replayed appends.

- [#4493](https://github.com/reddb-io/reddb/pull/4493) [`b3dfdfb`](https://github.com/reddb-io/reddb/commit/b3dfdfb141f55bb47048f8225f409ba4412114ba) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Split the embedded Node addon (`reddb.node`) into dedicated per-platform optional npm packages (`@reddb-io/red-addon-<platform>`) separate from the CLI binary packages (`@reddb-io/red-<platform>`). This keeps every npm platform package well below the 95 MiB unpacked budget and avoids downloading `reddb.node` when installing `@reddb-io/cli`.

## 1.64.2

### Patch Changes

- [#4469](https://github.com/reddb-io/reddb/pull/4469) [`7cea2c4`](https://github.com/reddb-io/reddb/commit/7cea2c4d8b9c98b7844014955331bcbf43e222d4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce query memory by retaining only the best matching rows during filtered table scans with column ordering and a small limit. ASK now samples 10 rows when an exploratory SELECT omits its limit. Explicit samples remain capped at 20.

## 1.64.1

## 1.64.0

### Minor Changes

- [#4447](https://github.com/reddb-io/reddb/pull/4447) [`38fc7ce`](https://github.com/reddb-io/reddb/commit/38fc7ce9c6e2e92c4dbd00887e241b049447e36c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Implement production Durable Streams (`CREATE STREAM`, `STREAM APPEND/READ/GET/LEN/SEEK/TRIM/COMPACT/ACK/NACK/GROUP`, transactional SQL `INSERT INTO <stream>` and `TABLE LEFT JOIN STREAM`, opt-in atomic CDC via `WITH EVENTS ... TARGET STREAM`, universal typed payloads including `VECTOR(...)` and `BLOB`, durable consumer groups with cooperative rebalance, Kafka `read_committed` LSO visibility, live `WAIT` tailing, `red.stream_*` virtual views, Prometheus `/metrics`, and Express Binary RedWire opcodes `0x37..=0x3B` with `StreamSubscribe` server push).

- [#4409](https://github.com/reddb-io/reddb/pull/4409) [`dcb7f81`](https://github.com/reddb-io/reddb/commit/dcb7f81e10e5629d05db87e969e3941a1f34139a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Select the newest row per tag or combination of columns with `LATEST ON timestamp PARTITION BY tags.host`. Filters apply before ranking and limits apply to the resulting groups.

- [#4410](https://github.com/reddb-io/reddb/pull/4410) [`f10d119`](https://github.com/reddb-io/reddb/commit/f10d119f0f6662240a010e01fca2fbe1b52c7616) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Discover metric names and labels with GET /api/v1/labels and GET /api/v1/label/:name/values. Both routes honor tenant, namespace and collection access, with optional time bounds, selectors and a result limit.

- [#4410](https://github.com/reddb-io/reddb/pull/4410) [`f10d119`](https://github.com/reddb-io/reddb/commit/f10d119f0f6662240a010e01fca2fbe1b52c7616) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add PromQL avg_over_time, min_over_time, max_over_time, count_over_time, and sum_over_time to instant and range metric queries.

- [#4410](https://github.com/reddb-io/reddb/pull/4410) [`a9ec413`](https://github.com/reddb-io/reddb/commit/a9ec4131ab6dc00ee5c8543117949bc95761905c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Pass a lookback duration to `CA_REFRESH(name, '2m')` or `CA_REFRESH(name, now_ns, '2m')` to include late samples in recent buckets as each refresh advances. The job limit covers both the lookback and new buckets. Lookback returns `NULL` if the job limit is shorter than one bucket or the statement lacks a current, unfiltered autocommit snapshot.

- [#4402](https://github.com/reddb-io/reddb/pull/4402) [`69134bf`](https://github.com/reddb-io/reddb/commit/69134bf473b85750af60f9e85973599dba8a93c9) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Build JSON arrays and objects in SQL with `JSON_BUILD_ARRAY` and `JSON_BUILD_OBJECT`. Read nested values with `JSON_EXTRACT_PATH_TEXT` or `JSONB_EXTRACT_PATH_TEXT`, including negative array indexes, and inspect JSON types with `JSONB_TYPEOF`.

- [#4410](https://github.com/reddb-io/reddb/pull/4410) [`a9ec413`](https://github.com/reddb-io/reddb/commit/a9ec4131ab6dc00ee5c8543117949bc95761905c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fill missing time buckets within an explicit query window with `time_bucket_gapfill`. Use `LOCF` to carry the previous observation forward or `INTERPOLATE` to estimate values between observations in each series.

- [#4410](https://github.com/reddb-io/reddb/pull/4410) [`a9ec413`](https://github.com/reddb-io/reddb/commit/a9ec4131ab6dc00ee5c8543117949bc95761905c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Use ASOF JOIN to match each row with the latest right-hand timestamp at or before it, optionally within one equality key. ASOF LEFT JOIN also keeps unmatched rows. The largest right-hand row ID wins timestamp ties.

### Patch Changes

- [#4419](https://github.com/reddb-io/reddb/pull/4419) [`401b34f`](https://github.com/reddb-io/reddb/commit/401b34fbb60559d104eb7fa1f8f5f009865d0ba1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow admitted HTTP ASK turns to outlive the handler deadline. Clients can stream progress and tool names, set planner effort and a USD budget per turn, and stop waiting without starting further provider requests after cancellation is detected.

- [#4444](https://github.com/reddb-io/reddb/pull/4444) [`924bbdd`](https://github.com/reddb-io/reddb/commit/924bbdd83b28c52e26ac6abe25840ab06afe5877) Thanks [@filipeforattini](https://github.com/filipeforattini)! - ASK limits exploratory SQL samples to 20 rows, reads resident data in batches and releases intermediate results before calling the model. Final queries keep their requested result size, and exact aggregates still use every matching row.

- [#4396](https://github.com/reddb-io/reddb/pull/4396) [`2e9abe9`](https://github.com/reddb-io/reddb/commit/2e9abe9f66df70184e37d9dc3cd4dc9d3b6f1a3d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `INSERT … ON CONFLICT DO UPDATE … RETURNING *` returns all columns when the row was already there. It returned only `rid` (B-1163).

- [#4396](https://github.com/reddb-io/reddb/pull/4396) [`2e9abe9`](https://github.com/reddb-io/reddb/commit/2e9abe9f66df70184e37d9dc3cd4dc9d3b6f1a3d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A PostgreSQL client that prepares an `INSERT … RETURNING *` gets the description of its columns. It was told that there are none, and then got rows (B-1164).

- [#4377](https://github.com/reddb-io/reddb/pull/4377) [`7f08376`](https://github.com/reddb-io/reddb/commit/7f0837608756d19b03443b258075d01d27fd35b7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A server with replicas commits transactions, `KV DELETE` and `KV INCR` without going through the changes that wait to be sent. There can be about 2,000 of them, and each such statement went through all of them twice, partly while the other writers waited.

- [#4387](https://github.com/reddb-io/reddb/pull/4387) [`19527ba`](https://github.com/reddb-io/reddb/commit/19527bad7ec16275a489bfe3f99778061a6dec15) Thanks [@filipeforattini](https://github.com/filipeforattini)! - After a checkpoint, metrics writes update the affected periods and series using saved points as well as recent ones. This also repairs duplicate rollups when their raw samples are still available. Retention removes expired samples from disk and keeps completed rollups, including when a late sample arrives for a retired period.

  When a legacy summary lacks enough information to reconstruct its value, retention preserves the affected raw samples and reports an error. Other series can still expire.

  Truncating a metrics collection starts a new set of summaries and write receipts. A reset that cannot fit its rollback data in memory is refused before deleting samples.

  Upgrade replicas before the primary. Avoid truncating or recreating metrics collections while nodes run different versions. Older replicas cannot apply the new reset records, and an upgraded replica stops if an older primary sends an ambiguous reset. Check that replication has caught up before resuming these operations.

- [#4388](https://github.com/reddb-io/reddb/pull/4388) [`ca9c39a`](https://github.com/reddb-io/reddb/commit/ca9c39a1ebdd9eecc1a42f634f85a6dfb6876393) Thanks [@filipeforattini](https://github.com/filipeforattini)! - RedDB reloads saved counter fields, modes, aggregation rules and worker intervals on restart and database replacement. Replicas keep pending amounts until the primary consolidates them or the replica is promoted. The primary commits each counter value with its applied markers and refuses a new amount before saving if the group would exceed the replication limit.

  Upgrade all nodes and verify counter state against the primary before failover. Older primaries did not replicate counter writes, and older replicas could consolidate amounts independently.

- [#4420](https://github.com/reddb-io/reddb/pull/4420) [`76d9523`](https://github.com/reddb-io/reddb/commit/76d952333387a0e62363ee9139c2e88eca107654) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The Helm chart now requires a persistent volume per cluster member and rejects conflicting cluster and serverless storage settings. Before upgrading an ephemeral cluster, preserve its data and migrate to a persistent StatefulSet. Existing persistent clusters keep their claim names and sizes.

- [#4444](https://github.com/reddb-io/reddb/pull/4444) [`924bbdd`](https://github.com/reddb-io/reddb/commit/924bbdd83b28c52e26ac6abe25840ab06afe5877) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up the first time-window query after reopening a hypertable. When full projection verification exceeds the memory budget, recovery can still build compact time bounds from disk and skip historical blocks outside the requested window.

- [#4410](https://github.com/reddb-io/reddb/pull/4410) [`842a904`](https://github.com/reddb-io/reddb/commit/842a9045fddd2192b5ef720b2cf0478a42c4f5a4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce the size of irregular gauge blocks by choosing a smaller existing encoding when the default encoding compresses poorly. Previously written blocks remain readable.

- [#4375](https://github.com/reddb-io/reddb/pull/4375) [`c327e68`](https://github.com/reddb-io/reddb/commit/c327e68a8498ba74b84a4870412c9984fe09a144) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A `KV DELETE` inside a transaction is no longer lost when another client changes the same key during the `COMMIT` (B-1207). A `KV INCR` in that moment could read the old value and store it again, one higher. Now it waits for the `COMMIT` and starts from nothing.

- [#4413](https://github.com/reddb-io/reddb/pull/4413) [`42c10a3`](https://github.com/reddb-io/reddb/commit/42c10a3c0e4447d37e00954e52d5cfdfc55f0cca) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Account for pending and deferred time-series points when estimating disk space for checkpoints.

- [#4444](https://github.com/reddb-io/reddb/pull/4444) [`924bbdd`](https://github.com/reddb-io/reddb/commit/924bbdd83b28c52e26ac6abe25840ab06afe5877) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accelerate embedded SQLite-parity workloads: fix aliased/`rid` index-seek bypass and truthful parameterized `EXPLAIN`, add cardinality-aware multi-predicate index selection and paged hash intersection, skip Zstd decompression on narrow paged projections, add lossless covering paged B-tree scans, wire the persisted BM25 inverted index and `$1` parameters to `SEARCH TEXT`, add zero-JSON binary N-API `queryDirect`/`querySync`/`prepare` with concurrent reads, coalesce bulk checkpoints and advance `SERIAL` on `bulkInsert`, and optimize `WHERE rid IN (...)` + expression hash joins.

- [#4411](https://github.com/reddb-io/reddb/pull/4411) [`53eb26a`](https://github.com/reddb-io/reddb/commit/53eb26a4a8e948a6692f4fbd4eb9b4e3d2309998) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce allocations when queries filter or return time-series tags, preserving the JSON representation of tag values.

- [#4390](https://github.com/reddb-io/reddb/pull/4390) [`4d842e7`](https://github.com/reddb-io/reddb/commit/4d842e712805971ca861a7c203a30f9a7de1c5a4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A disk that gets full no longer stops all writes until a restart (B-1151). Before, the first write that didn't fit failed in the middle of a save, and the server refused every later write even when there was space again. Now `INSERT`, `UPDATE` and `CREATE` are refused with `507` before anything is written when less than 64 MB is left, or less than a tenth of a small disk. `DELETE`, `DROP` and `TRUNCATE` go on until half of that is left, so space can be made from inside. Reads always work. Rows that were deleted are room for new ones. Writes go on by themselves when there is a little more space than that again. `/health` stays at `200` with the state `degraded`, and `/ready` and `/ready/write` answer `503` in the meantime.

  The server also takes a checkpoint before its log needs the space that is left. A checkpoint that has to write a whole table again is refused if that doesn't fit, and one in the background writes the other tables. On a primary the error also says how much space the log for the replicas holds. `RED_DISK_RESERVE_BYTES` changes the 64 MB; `0` turns the check off. If another program fills the disk to the last byte during a write, a restart is still needed.

- [#4409](https://github.com/reddb-io/reddb/pull/4409) [`dcb7f81`](https://github.com/reddb-io/reddb/commit/dcb7f81e10e5629d05db87e969e3941a1f34139a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Group time series by stored tags, including qualified names and aliases, and keep missing tags distinct from same-named sample fields in aggregate queries.

- [#4401](https://github.com/reddb-io/reddb/pull/4401) [`bad39e5`](https://github.com/reddb-io/reddb/commit/bad39e5313d02bda7c47091ec65db6cae15f1df7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve the grouping of each condition in chained `where()` calls so an `OR` cannot change which rows the other filters select. Accept `bigint` query parameters in the Node and browser TypeScript declarations. Return large integer values in gRPC query rows as `bigint` without rounding them.

  The gRPC server uses exponent notation for large whole-valued floats so clients can distinguish them from integer tokens. Upgrade the server before the JavaScript client when reading these floats. Convert `bigint` values to decimal strings before serializing rows as JSON.

- [#4399](https://github.com/reddb-io/reddb/pull/4399) [`43bcf19`](https://github.com/reddb-io/reddb/commit/43bcf19014b8141aea36d5fe9dd2e880ecbca7a9) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Resume HTTP key and prefix watches after pages with no matching changes. The JavaScript client exposes the scanned position through an optional `onCursor` callback after the page is consumed. Invalid `since_lsn` values now return HTTP 400.

- [#4372](https://github.com/reddb-io/reddb/pull/4372) [`f06b40b`](https://github.com/reddb-io/reddb/commit/f06b40bd152c7231526960390ae2de7922b9e8c7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - In a cluster, a read failed with "range ownership changed during distributed read" after 16 seconds whenever one server had more than 4 MiB to answer, also with a `LIMIT`. Servers now accept answers from each other up to the limit that they send with (`REDDB_GRPC_MAX_MESSAGE_BYTES`, 32 MiB unless set). A larger answer is refused at once with a message that says so, and no server counts as lost because of it. The gRPC client of the Rust library and of `red` accepts the same size; until now it refused an answer above 4 MiB (B-1210).

- [#4382](https://github.com/reddb-io/reddb/pull/4382) [`4c4a6ea`](https://github.com/reddb-io/reddb/commit/4c4a6ead760afc1c32dea73f317869af1f8452ea) Thanks [@filipeforattini](https://github.com/filipeforattini)! - In a cluster, `SELECT ... LIMIT n` without `ORDER BY` now takes at most `n` rows (and those that `OFFSET` skips) from each server. Until now every server sent all rows that matched, and the first one threw most of them away (B-1210).

- [#4257](https://github.com/reddb-io/reddb/pull/4257) [`297c13a`](https://github.com/reddb-io/reddb/commit/297c13a05a5ea63f70980d88835f6f9b01f5a84c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - An error that a RedWire or PostgreSQL client sees as "internal error; see the server log" is now in the server log.

- [#4393](https://github.com/reddb-io/reddb/pull/4393) [`2187f56`](https://github.com/reddb-io/reddb/commit/2187f560860e0d958816e0f18a4118695719db3d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - An `UPDATE` or a `PATCH` of a document no longer changes the numbers in its other fields. A number beyond 64 bits, or with more digits than a floating-point number holds, was stored as the object `{"$decimal": "..."}` when any field of the document changed: the digits stayed, but `WHERE` no longer found it. `SET n = 9007199254740993` and larger numbers had the same fault, and so had `red dump`. A `PATCH` with `operations` on a table no longer writes the columns that it doesn't name. Documents that already have such an object keep it until the field is set again.

- [#4411](https://github.com/reddb-io/reddb/pull/4411) [`af247cb`](https://github.com/reddb-io/reddb/commit/af247cb0755de317d866ec415424343dd77d0e02) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce write stalls on large time series by checkpointing new points in bounded batches while preserving existing compressed blocks.

- [#4412](https://github.com/reddb-io/reddb/pull/4412) [`c96f730`](https://github.com/reddb-io/reddb/commit/c96f7301eecf781fdc58a4e45c522ab9b5b04353) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wait for an in-flight queue removal to reach the write-ahead log before reporting an empty queue to another client.

- [#4369](https://github.com/reddb-io/reddb/pull/4369) [`34e0442`](https://github.com/reddb-io/reddb/commit/34e0442244fcaea2af64d44a078edad299c2d400) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A replica that receives changes faster than it applies them no longer loses a part of them and asks for it again. Until now it logged `stopped following the primary` with a gap, wrote `operator/replication_broken` to the audit log and could show old data for up to 30 seconds, although it went on by itself.

- [#4391](https://github.com/reddb-io/reddb/pull/4391) [`c7ada0d`](https://github.com/reddb-io/reddb/commit/c7ada0d5021d61751a057ffaf9676044a655e8f8) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A replica saves before so many rows of a table have changed that the save writes the whole table again. A primary did so already. The saves of a replica are therefore shorter, and need less room on the disk.

- [#4410](https://github.com/reddb-io/reddb/pull/4410) [`842a904`](https://github.com/reddb-io/reddb/commit/842a9045fddd2192b5ef720b2cf0478a42c4f5a4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up repeated latest-point queries for a single in-memory time series while preserving visibility checks and timestamp tie ordering.

- [#4400](https://github.com/reddb-io/reddb/pull/4400) [`510f870`](https://github.com/reddb-io/reddb/commit/510f870e54224c57dd4dfdcf7512a4056d38c0c7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Return calendar values for `EXTRACT` on dates and timestamps instead of silently returning null. This covers year, month, day, quarter, day of week and ISO day of week, including dates before 1970.

- [#4437](https://github.com/reddb-io/reddb/pull/4437) [`7af6520`](https://github.com/reddb-io/reddb/commit/7af652001e3fccc0113d8fe27c9b433e975fd509) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Set `primary.persistence.existingClaim` in the Helm chart to mount an existing PersistentVolumeClaim on a standalone writer. The claim stays under its owner's control.

- [#4409](https://github.com/reddb-io/reddb/pull/4409) [`dcb7f81`](https://github.com/reddb-io/reddb/commit/dcb7f81e10e5629d05db87e969e3941a1f34139a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Read fewer pages when finding the latest measurements for a tag, including queries with a time range.

- [#4410](https://github.com/reddb-io/reddb/pull/4410) [`842a904`](https://github.com/reddb-io/reddb/commit/842a9045fddd2192b5ef720b2cf0478a42c4f5a4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse repeated tag sets within a multi-row time-series INSERT to reduce JSON processing and series lookups.

- [#4410](https://github.com/reddb-io/reddb/pull/4410) [`842a904`](https://github.com/reddb-io/reddb/commit/842a9045fddd2192b5ef720b2cf0478a42c4f5a4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse a bounded time-series dictionary for tag filters and sample reads. Dictionary changes invalidate cached matches, including previously missing tags.

- [#4412](https://github.com/reddb-io/reddb/pull/4412) [`95a78d5`](https://github.com/reddb-io/reddb/commit/95a78d5d170542a6b311038f91ad623bea03df1e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up repeated counts on saved tables and time ranges. Reduce temporary allocations in foreign key checks and replica acknowledgments, and spend less time classifying RedWire queries.

## 1.63.0

### Minor Changes

- [#4404](https://github.com/reddb-io/reddb/pull/4404) [`cc946a4`](https://github.com/reddb-io/reddb/commit/cc946a42bfe044886b20620b300772e51a0dbcdb) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Read fields inside document arrays with paths like `items[0].sku`. Filter documents before building result rows for supported aliases, JSON projections and exact `= ANY(tags)` matches. Inspect the work in `EXPLAIN ANALYZE`.

### Patch Changes

- [#4403](https://github.com/reddb-io/reddb/pull/4403) [`1979f38`](https://github.com/reddb-io/reddb/commit/1979f38b469c0c85f5a2e3c6a8f831c918052dc3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - After a failed `MERGE`, `UPDATE FROM` or `DELETE USING`, the transaction returns to the caller's savepoint or outer transaction. Repeated failures no longer leave internal savepoints open.

- [#4405](https://github.com/reddb-io/reddb/pull/4405) [`c4d306d`](https://github.com/reddb-io/reddb/commit/c4d306d9b69a34c2bcc92da589e99a6bb3c2316d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce the cost of reading document fields and filtering arrays after a checkpoint. Reuse decompression buffers across entries on the same page, move sorted results without copying each row and decode stored vector components in batches.

- [#4406](https://github.com/reddb-io/reddb/pull/4406) [`f9f3647`](https://github.com/reddb-io/reddb/commit/f9f3647896fd178b70b6900a1c891e9d3a9635ee) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce copying for graph pattern matches, hybrid search results and filtered SQL queries with aliases. Reuse time series tags while the series catalog stays unchanged.

## 1.62.37

### Patch Changes

- [#4366](https://github.com/reddb-io/reddb/pull/4366) [`2de88b5`](https://github.com/reddb-io/reddb/commit/2de88b53c9a102c5d0736e9dd92fa92fd25f3a5b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Statements in a transaction cost less CPU time, above all `BEGIN`, `COMMIT` and `ROLLBACK` (B-1037). Log lines of a statement no longer have the field `query_len`; `conn_id` and `tenant` stay.

- [#4359](https://github.com/reddb-io/reddb/pull/4359) [`4109642`](https://github.com/reddb-io/reddb/commit/410964221a7dcd0d51fcde0d9fd36146dcc2a81d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A call that stores a list of items stores all of them or none. When one item was refused, the call answered with an error, but the items before it stayed, so sending the list again stored them twice. This is fixed for `POST /collections/{name}/bulk/nodes`, `bulk/edges`, `bulk/vectors` and `bulk/documents`, the same calls over gRPC, and `bulk_insert` of the client libraries. A server with replicas refuses such a list as a whole if it has more than 65,536 items or needs more than 4 MiB in the replication log. In a cluster, the items before the refused one still stay. (B-1074)

- [#4359](https://github.com/reddb-io/reddb/pull/4359) [`5d5c461`](https://github.com/reddb-io/reddb/commit/5d5c4614a62f4e1c4051873d4be81988186bce7f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The RedWire calls `BulkInsertPrevalidated` and `BulkStreamStart` to `BulkStreamCommit` keep the rules of the table, as every other insert does. For a table without a primary key or a unique column they stored rows that `NOT NULL`, `CHECK` or the type of a column refuses, and they did not fill in a `DEFAULT`. (B-1075)

- [#4359](https://github.com/reddb-io/reddb/pull/4359) [`bf759fe`](https://github.com/reddb-io/reddb/commit/bf759feff02d7515266d49dc3f26b4f6b782c10f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A new row, node, edge or vector with a name that the server doesn't know is refused over HTTP, gRPC and RedWire, and the message names all of them. Until now the answer was OK and the value was lost. Write the values of a row into `fields`, those of a node or edge into `properties`, and those of a vector into `metadata`. A row or node that a client library sends without these objects still works. (B-1076)

- [#4359](https://github.com/reddb-io/reddb/pull/4359) [`3546bf8`](https://github.com/reddb-io/reddb/commit/3546bf8cc69bb9b4ddf10d4836b533c8a6584988) Thanks [@filipeforattini](https://github.com/filipeforattini)! - One `UPDATE` can no longer give several rows the same value in a unique column. This also holds for several columns together and for generated columns (B-1125).

- [#4359](https://github.com/reddb-io/reddb/pull/4359) [`1d02ba2`](https://github.com/reddb-io/reddb/commit/1d02ba2f69c3117b93c2dd0cd34a16e0053cd52a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The Rust client and `red_client` return whole numbers beyond 9,007,199,254,740,991 as numbers over HTTP, RedWire and gRPC. Until now a program got the text `{"$int":"9007199254740993"}`. Decimals come as their digits. From an embedded database, the client returned a `DECIMAL` without its decimal point: 123.4567 came as 1234567. Very large floating-point numbers over gRPC stay floating-point numbers (B-1168).

- [#4359](https://github.com/reddb-io/reddb/pull/4359) [`81be719`](https://github.com/reddb-io/reddb/commit/81be7191e0464318e0ffb9ff5e917d5403f2da55) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `INSERT` and `UPDATE` refuse a value for a generated column. It was accepted and ignored, and the column kept the value of its expression.

- [#4366](https://github.com/reddb-io/reddb/pull/4366) [`cf79997`](https://github.com/reddb-io/reddb/commit/cf7999764effeed1a29765b47ffc2cd918e33a89) Thanks [@filipeforattini](https://github.com/filipeforattini)! - In a cluster, `INSERT ... ON CONFLICT (column) DO UPDATE` is refused if the conflict columns don't include the one that places the rows, usually `id` (B-1202). The server of the new row ran it before, but the row to update could belong to another server: its copies then had different values, or both rows were stored. `ON CONFLICT (id) DO UPDATE`, `DO NOTHING` and a single server work as before.

- [#4359](https://github.com/reddb-io/reddb/pull/4359) [`7e2fa23`](https://github.com/reddb-io/reddb/commit/7e2fa23a67d84df7306fb9fe53d803862c4364c9) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `WHERE x NOT BETWEEN a AND b` works. Before, it was a syntax error, and only `NOT (x BETWEEN a AND b)` was accepted. Both choose the same rows.

- [#4366](https://github.com/reddb-io/reddb/pull/4366) [`1ea72b8`](https://github.com/reddb-io/reddb/commit/1ea72b81316b5ab713c9997584ac36adf9bdab4a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `CREATE TABLE`, `ALTER` and `DROP` no longer decode and encode the definitions of all tables several times (B-1096). With 1,000 tables, one more takes about 75 ms instead of 470. The format of the file is the same.

- [#4359](https://github.com/reddb-io/reddb/pull/4359) [`3f31152`](https://github.com/reddb-io/reddb/commit/3f31152fe39773885a5254b39dc1b259d7f02fe8) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Two `ENUM` columns with different lists of values no longer match by their place in the list. Such a statement is now an error.

- [#4381](https://github.com/reddb-io/reddb/pull/4381) [`8016333`](https://github.com/reddb-io/reddb/commit/8016333d4e70f0513d6495fcdb1dcf22a5849b15) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The health check no longer answers 503 when a table is created or dropped at the same moment.

- [#4359](https://github.com/reddb-io/reddb/pull/4359) [`5940899`](https://github.com/reddb-io/reddb/commit/5940899e11b4bce089ff5cfe845bf0a93cf54a5d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `KV PUT` stays fast after a checkpoint. It looked for older entries of the key among all entries changed since the last checkpoint, so each one took longer than the one before. Reads of one configuration key had the same cost.

- [#4366](https://github.com/reddb-io/reddb/pull/4366) [`41a971f`](https://github.com/reddb-io/reddb/commit/41a971f5334556bf8087758fc20d2e35a14a3f08) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `SERIAL` and identity columns go on with the right number on a server that was a replica, and after a restore to a point in time. Before, they started again at a number that was already in use: an `INSERT` was refused as a duplicate, or without a primary key the same number was stored twice. The first `INSERT` into such a table compares the counter with the stored rows once. That also repairs databases that already have the fault.

- [#4359](https://github.com/reddb-io/reddb/pull/4359) [`99733e6`](https://github.com/reddb-io/reddb/commit/99733e69b98c6f3ea2dc294e7d904df51c528b0e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Two overlapping pushes with the same `DEDUP` key no longer store two messages when one of them is in a transaction. The `COMMIT` that comes second is now refused with a serialization conflict, also when a checkpoint ran in between.

- [#4359](https://github.com/reddb-io/reddb/pull/4359) [`b55913d`](https://github.com/reddb-io/reddb/commit/b55913d8442aeb12e9300e3f6b79cb172e845621) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The replication log of a primary gets shorter again while its replicas follow.

  - **The log `data.rdb.logical.wal` no longer grows without end** when every replica has the newest changes. Before, the cleanup never started for a connected replica, and only a restart of the primary made the file small. Now it is made smaller each time when at least 64 MB can go.
  - **A replica that is behind keeps its place.** The primary keeps every change that a replica still needs, also when it was away for a long time. The log then stays large until that replica has caught up.
  - **After an upgrade, a large log shrinks by itself** once all replicas have caught up and new changes arrive. You don't need to do anything.
  - **Writes go on while a large log is made smaller.** Before, a replica that came back after a long time could stop all writes of the primary for as long as the rest of the log was copied.

- [#4394](https://github.com/reddb-io/reddb/pull/4394) [`1bbdb1a`](https://github.com/reddb-io/reddb/commit/1bbdb1a67d9e9bdbdc8c46d30383911f30a77287) Thanks [@filipeforattini](https://github.com/filipeforattini)! - An autocommit `INSERT` into an unversioned time series now makes all its points visible together. Previously, if the server shut down during the statement, the primary could save the first points while the replicas received none.

## 1.62.36

### Patch Changes

- 7531c32: A `JOIN` and a nested `SELECT` read a `VIRTUAL` generated column as they read a `STORED` one. They read `NULL` instead: a `JOIN` showed an empty column and found no rows by it, and `DELETE … WHERE NOT EXISTS (… = t.virtual_column)` deleted every row (B-1171).
- 8bd2cff: A table that was dropped, emptied or made again while another client had changed it in an open transaction no longer gets the rows of that transaction back after a restart, or on a replica.
- 0fab9ea: `SEARCH SPATIAL`, and `RETURNING *` of a write to existing rows, answer like a `SELECT` of the same collection.
- 0fab9ea: `VIRTUAL` generated columns behave like stored columns in more places. An error in the expression of a column names the column and what failed.

## 1.62.35

### Patch Changes

- [#4355](https://github.com/reddb-io/reddb/pull/4355) [`f67359c`](https://github.com/reddb-io/reddb/commit/f67359cd3fda5a6d490fef0dd8fd097269156030) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A server that was killed while it saved column blocks lost the pages of these blocks: the file kept them for good and grew with every such kill, and the commands that recover a damaged file (`red salvage-paged-indexes`, `red salvage-paged-collections`, and `red recover-paged-wal` with vectors) refused it. The next start now finds these pages and uses them again. `red salvage-paged-indexes` and `red recover-paged-wal` also accept files with pages that older versions lost, leave them out and say how many there were; `red salvage-paged-collections` does so for column blocks (B-1000, B-1021).

- [#4350](https://github.com/reddb-io/reddb/pull/4350) [`204e284`](https://github.com/reddb-io/reddb/commit/204e28440588639b778e784147781aee7d37566d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reads by primary key or by an index no longer wait while a checkpoint writes the catalog, and one waiting read no longer stops the other connections.

- [#4350](https://github.com/reddb-io/reddb/pull/4350) [`36297bd`](https://github.com/reddb-io/reddb/commit/36297bd398342019e897123be03cf42822bb636b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `QUEUE PUSH`, `QUEUE MOVE` and `COPY` beside `DROP` and `TRUNCATE`: a message for a queue that is dropped at that moment is refused with "queue not found". Before, the queue came back without its definition. `COPY` stops with an error when its table is dropped or truncated between two of its batches. Before, it created the table again without its columns, or reported rows as stored that were gone.

- [#4350](https://github.com/reddb-io/reddb/pull/4350) [`9f8cb2d`](https://github.com/reddb-io/reddb/commit/9f8cb2d08b3cae814eeba41f16ccbf4cbb0c410b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `INSERT INTO ... SELECT *` stores each value in the right column. Two cases are repaired. With `SELECT *` from another `SELECT` or a `WITH` query, values could end up in the wrong column without an error. `INSERT INTO b SELECT * FROM a` was refused, or stored system fields of the rows if the number of columns happened to be the same; it now copies the declared columns of `a` in their order. The statement is refused and asks for the names of the columns when their order isn't known, as with documents, a `JOIN` or a `UNION`, and when a row has a value in a field that its table doesn't declare. A source without rows inserts nothing.

- [#4355](https://github.com/reddb-io/reddb/pull/4355) [`1f7de00`](https://github.com/reddb-io/reddb/commit/1f7de00d733278ab975a708e781842566ce39443) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `UPDATE` and `DELETE` read a `VIRTUAL` generated column as `SELECT` does. They read `NULL` instead: `WHERE` could change or delete rows that the same `SELECT` does not find, or find none, and `SET n = virtual_column` stored `NULL` (B-1169). `RETURNING` shows these columns now, also for `DELETE` and `ON CONFLICT` (B-1165).

- [#4355](https://github.com/reddb-io/reddb/pull/4355) [`afadab6`](https://github.com/reddb-io/reddb/commit/afadab60e961b21f35ef3c31317b60da12117771) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The Bun client returns large whole numbers as `bigint` and a `DECIMAL` as its digits from `queryParsed`. Before, they came as `{"$int":"9007199254740993"}` and `{"$decimal":"123.4567"}` (B-1178).

- [#4350](https://github.com/reddb-io/reddb/pull/4350) [`3efff82`](https://github.com/reddb-io/reddb/commit/3efff82f218bbe78e4d09e09aa0c131d9f1ca61d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The metrics address (`RED_METRICS_BIND`) serves only `/metrics`, `/health/*` and `/ready/*`. It also served `/api/v1/query`, `/api/v1/query_range` and `/api/v1/write`, so on a server without a required login anyone who reached it could store samples. These routes stay on the main address.

  With `RED_ADMIN_TOKEN` set and policies in use, `/metrics`, `/admin/status` and `/admin/audit` accept that token again. Before, they answered `401` to everybody.

- [#4355](https://github.com/reddb-io/reddb/pull/4355) [`58c151e`](https://github.com/reddb-io/reddb/commit/58c151e67044dc1f3369dd4ef63fa9be7e438f4c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The first save after a large load waits for the disk far less often. It flushed the disk eight times for every column block it wrote into a free page (B-982).

- [#4338](https://github.com/reddb-io/reddb/pull/4338) [`910e103`](https://github.com/reddb-io/reddb/commit/910e103c6be3130deeb42c4ede7bfb969e7a183b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - After a range of a cluster got a new owner, a copy could keep rows that only the former owner had sent, and confirm rows of the new owner without storing them. Such a copy now confirms nothing until it has received a full copy (B-1115).

- [#4350](https://github.com/reddb-io/reddb/pull/4350) [`4686959`](https://github.com/reddb-io/reddb/commit/4686959830a29eb3739b7b08a98e870068472b93) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `/health`, `/ready` and `/metrics` no longer wait for a large statement or a checkpoint (B-1133). They waited until the store was free, up to 30 seconds, and then answered `503`, so a container platform could restart a healthy server in the middle of its work. Now they give the last finished report if a new one isn't ready at once; `reddb_metrics_age_seconds` says how old the metrics are. If no report can be made for five minutes, `/health` answers `503`, because then the server hangs.

  After a write to the disk has failed, the server refuses all writes until it is started again, and now these pages say so: `/health` answers `503`. On a full disk, where a restart doesn't help, `/health` stays at `200` with the state `degraded`, and `/ready` and `/ready/write` answer `503`.

- [#4338](https://github.com/reddb-io/reddb/pull/4338) [`912f263`](https://github.com/reddb-io/reddb/commit/912f26344795a61e18c56bfbbda991e304abc934) Thanks [@filipeforattini](https://github.com/filipeforattini)! - In a cluster of five or more servers without `REDDB_CLUSTER_VOTERS`, a leader that lost the majority no longer lets the servers it still reaches write (B-1105).

- [#4339](https://github.com/reddb-io/reddb/pull/4339) [`cf0dcea`](https://github.com/reddb-io/reddb/commit/cf0dcea2d1d7f2889f330820181f8dbd109a6080) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Joins, vector searches and `EXPLAIN` no longer slow down with the number of rows in other tables. To plan such a statement, the server walked all rows in memory, of every table, up to three times, and read the stored description of the whole database. Now it reads the row counters and keeps the list of indexes until it changes. `CONFIG` commands, `DROP` and `TRUNCATE` did the same to learn the kind of one collection (B-1094).

- [#4238](https://github.com/reddb-io/reddb/pull/4238) [`737d55d`](https://github.com/reddb-io/reddb/commit/737d55dcad3500bfb47a73f0fccc3763b09c1b8f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Starts and checkpoints that compare a whole table with its saved rows need less CPU. The checksum of a saved page was calculated again for every row on it; now it is calculated once for the page.

- [#4339](https://github.com/reddb-io/reddb/pull/4339) [`e43190a`](https://github.com/reddb-io/reddb/commit/e43190a9f64115fb5dbc11a98dc3cb8834c5d0f8) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A save, and a definition such as `CREATE TABLE`, no longer walks all rows in memory twice while writers wait. It did so to count the links between entities and to find out what each collection holds. The tables now know that by themselves (B-1095).

- [#4350](https://github.com/reddb-io/reddb/pull/4350) [`c60dd1c`](https://github.com/reddb-io/reddb/commit/c60dd1c646bb371eb1cbe1a9dd1fcbc25eb76afd) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Two transactions that change the same row can no longer both be confirmed. When a checkpoint ran between them, the second `COMMIT` could answer OK, and a confirmed `DELETE` then had no effect. The second one is now refused with a serialization conflict in every case, as without a checkpoint. A server that keeps all rows in memory was not affected.

## 1.62.34

### Patch Changes

- b5e475d: In a cluster, an `INSERT` of several rows and statements with `WITHIN TENANT` run on all servers that hold the data. An `INSERT` into a table must name the column that places its rows, unless the session already gives its value.
- b5e475d: `red connect` and a replica take `host:port`, `grpc://` and `http://` as the address of a server over gRPC. `red connect` refuses another scheme with a message.
- b5e475d: The system views, and statements that waited for a changed definition, use the current definitions.

## 1.62.33

### Patch Changes

- [#4312](https://github.com/reddb-io/reddb/pull/4312) [`119c3cb`](https://github.com/reddb-io/reddb/commit/119c3cb6ed86f3323931130fd4298dde56a6aa2c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A vector collection no longer makes the database file larger with every start. Until now each `INSERT` also wrote the search code of the vector to pages of its own that nothing ever read, and the first `INSERT` after a start reserved at least 1 MB of new ones for each collection.

- [#4332](https://github.com/reddb-io/reddb/pull/4332) [`ef49e4f`](https://github.com/reddb-io/reddb/commit/ef49e4f4e5164bf4e8421dd51ec7f9eb4b4937b7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A commit with more than 16,384 rows no longer makes the next checkpoint copy every other changed table. Only the table of that commit is copied. The others are saved row by row, as after small commits.

- [#4288](https://github.com/reddb-io/reddb/pull/4288) [`308fcaf`](https://github.com/reddb-io/reddb/commit/308fcaffe670fc210fd3be9c07ce40211df8bc4a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Loads no longer get slower as the table grows. The index of a primary key was stored in the order of a hash, so a load wrote nearly every page of it at each checkpoint. Indexes of new tables, and new indexes, now have the order of their keys: numbers, texts and UUIDs, also two columns together. Indexes that exist keep their order (B-992).

- [#4320](https://github.com/reddb-io/reddb/pull/4320) [`5eb7a35`](https://github.com/reddb-io/reddb/commit/5eb7a35850ad31fcc2453dfb0481e61a836803f0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `COUNT`, `SUM`, `MIN`, `MAX`, `AVG`, `GROUP BY`, `HAVING`, `DISTINCT` and window functions now work directly on the `red.*` lists, for example `SELECT COUNT(*) FROM red.collections`. Until now they returned one row per entry, with `null` instead of the number.

- [#4284](https://github.com/reddb-io/reddb/pull/4284) [`1c1ba48`](https://github.com/reddb-io/reddb/commit/1c1ba48a631b8260e5166114c1846676e712e5fa) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A durability that you set with `SET CONFIG durability.mode` also counts after a restart. Before, a server with `REDDB_DURABILITY=async_window(1000)` went back to that mode, and a crash could lose confirmed rows. If you start the server with another `REDDB_DURABILITY`, that one counts. `PUT /config/durability.mode` now changes the mode too, and `SHOW CONFIG` shows the mode in use. After such a server is switched to `sync`, a write no longer takes a full second. If you set a mode with an earlier version, set it once again.

- [#4334](https://github.com/reddb-io/reddb/pull/4334) [`23c88c4`](https://github.com/reddb-io/reddb/commit/23c88c40951e3280b47229a44bdf384a74af75d4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A cluster without `REDDB_CLUSTER_VOTERS` could give the data of a healthy member to another one because one heartbeat answer came late, and writes that were already confirmed could then be missing. The default time for this was shorter than the pause between two heartbeats. It now follows the lease, as with `REDDB_CLUSTER_VOTERS`, and a lower `REDDB_CLUSTER_FAILOVER_MS` is raised with a line in the server log. The lease now starts at the last answer that the leader got from the member, so a heartbeat that arrives late no longer extends it.

  After a member dies, its part of the data therefore takes no writes for about 20 seconds with the default profile (14 to 22 measured) and 13 seconds with the aggressive one, instead of 1 to 2. The lease in such a cluster is shorter than before to keep this time low: 10 seconds instead of 30 with the default profile (B-1105).

- [#4237](https://github.com/reddb-io/reddb/pull/4237) [`c6c5ace`](https://github.com/reddb-io/reddb/commit/c6c5aceada32e7a671698f218cc77ca9345fbb64) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A primary starts faster. It read its replication log twice, field by field, and kept every record in memory; now it reads it once, through a buffer, and keeps none.

## 1.62.32

### Patch Changes

- [#4329](https://github.com/reddb-io/reddb/pull/4329) [`c7e58fc`](https://github.com/reddb-io/reddb/commit/c7e58fc46d41b9c36848a28150ab86185ed2551d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A `PATCH` of a document no longer deletes the document because it has a field called `ttl`, `ttl_ms`, `expires_at`, `_ttl`, `_ttl_ms` or `_expires_at`. Such a name is a field when the document has it and the `PATCH` changes other fields too. `{"ttl": "30m"}` alone still sets the lifetime. (B-1051)

  A `PATCH` of a row, node, edge, vector or key with a name that the server doesn't know is refused, and the message names all of them. Until now the answer was OK and the value was lost. Values to change belong into `fields`. (B-1057)

  `ttl`, `ttl_ms` and `expires_at` beside `body` in a new or replaced document, and beside `value` in a key, now set the lifetime. Until now they were ignored. Any other name there is refused. (B-1058)

- [#4329](https://github.com/reddb-io/reddb/pull/4329) [`7d5169f`](https://github.com/reddb-io/reddb/commit/7d5169fec3fd7da7d8ce090076548a53ae90bf5b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `INSERT` and `UPDATE` store the value of a declared column called `_ttl`, `_ttl_ms` or `_expires_at`. Until now the value set the lifetime of the row, and the column stayed empty. A table without such a column works as before. (B-1059)

- [#4313](https://github.com/reddb-io/reddb/pull/4313) [`a921d51`](https://github.com/reddb-io/reddb/commit/a921d519abac4ea56779866eff0d4d7e6c0704b4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Writes to other tables no longer wait for the disk together with the queue commands `PUSH`, `READ`, `ACK`, `NACK` and `POP` on a server without replicas (B-855).

- [#4331](https://github.com/reddb-io/reddb/pull/4331) [`a04c49f`](https://github.com/reddb-io/reddb/commit/a04c49f6742a944996c05bd49f352654c6814aff) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `COMMIT` no longer gets slower with the number of tables. Each one copied the definition of every table to see whether a graph has rules; now that answer is kept until a definition changes (B-1111).

- [#4331](https://github.com/reddb-io/reddb/pull/4331) [`1cc7eb4`](https://github.com/reddb-io/reddb/commit/1cc7eb4bdef919a564d73c2c94581b636d5f58b0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Servers with many tables and little free memory write faster: the memory of all tables is counted again only when a statement might not fit, no longer for every statement and every `COMMIT`.

- [#4330](https://github.com/reddb-io/reddb/pull/4330) [`c566963`](https://github.com/reddb-io/reddb/commit/c5669636845f5aa427926e02b26d850a4c1800c5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `CREATE VIEW`, `DROP VIEW` and other definitions no longer wait for seconds, or give up after 5 s, beside reads of the same table or view that overlap: new reads let a waiting definition go first for at most 0.1 s in each second, so one long read does not stop the others (B-1093).

- [#4295](https://github.com/reddb-io/reddb/pull/4295) [`3c9ca67`](https://github.com/reddb-io/reddb/commit/3c9ca672a063296f23bfc1337bb0e4b82fdd7f78) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `SELECT *` lists every column that some row of the answer has. Before, a column that only a few rows have could be missing in the whole answer, without an error: with documents that have different fields, and with tables after `ADD COLUMN`. The same is true for the rows of the other servers of a cluster. `SELECT *` is also faster and needs less memory: rows with the same columns share the names. A `UNION` of two `SELECT *` still needs the same number of columns on both sides, as in PostgreSQL: if one side has a column more that was left out before, the statement is refused now. (B-475)

## 1.62.31

### Patch Changes

- [#4316](https://github.com/reddb-io/reddb/pull/4316) [`f1fa176`](https://github.com/reddb-io/reddb/commit/f1fa176846a1e55436ffbb5f926ec1206107987d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A server that writes a lot no longer becomes slow for minutes. Once a table had about 100,000 row versions without a checkpoint, its statements spent most of the processor time counting changed rows for a checkpoint that could not use the count. In the worst case 35,000 statements a second fell to a few hundred.

- [#4317](https://github.com/reddb-io/reddb/pull/4317) [`5a0f7ec`](https://github.com/reddb-io/reddb/commit/5a0f7ec920dc661dbbb0ca5af133e541d99034c1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `PATCH /collections/{name}/kvs/{key}` changes the value of the key and nothing else. The key keeps its tags and still ends when it was to end; before, both were gone after the first `PATCH`. Several `PATCH`es of one key at the same moment are all kept, and none of them can answer that a key doesn't exist while it does (B-1061).

- [#4321](https://github.com/reddb-io/reddb/pull/4321) [`0297a14`](https://github.com/reddb-io/reddb/commit/0297a14bb6c5a995ae54f8434c413d5f0930077e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - On a primary, `CREATE TABLE` with a `PRIMARY KEY` and an `INSERT` beside it no longer answer `commit_uncertain` with "replicated collection creation conflicts with …". Two copies of the same definition could look different.

- [#4323](https://github.com/reddb-io/reddb/pull/4323) [`aafc127`](https://github.com/reddb-io/reddb/commit/aafc127a303a5b28e6ead838e02264186416b554) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A search by an index that starts at the same moment as a save no longer reads the index while the save changes it. In rare cases the search could miss a row, or the index answered with errors until the next restart.

- [#4315](https://github.com/reddb-io/reddb/pull/4315) [`a5c9d97`](https://github.com/reddb-io/reddb/commit/a5c9d97c96b466963c6617942402b68170938683) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A client that asks a primary for its new records gets the right position with them (B-1124). Since 1.62.29 the answer could hold a record after the position it named, because the log file is written a moment later than the records in memory. Replicas were not affected.

## 1.62.30

### Patch Changes

- 7322bd1: This patch updates access rules, accounts and writes to the fields of a document.
- 97db3dc: Make `SELECT COUNT(*), SUM(column)` answer while a large `UPDATE` or a checkpoint runs, instead of waiting for its end.

  No statement waits for that end any more because it reads a setting first.

- 5b3bd85: `AS OF` in a subquery, a `WITH` query or a view is an error now (B-478). Before, it was ignored there without an error, so `DELETE FROM users WHERE id IN (SELECT id FROM users AS OF TAG 'v1')` also deleted rows that were added after `v1`.

  `SELECT * FROM users AS  OF TAG 'v1'` returns the rows of `v1`, also with more than one space, a line break or a comment between `AS` and `OF` (B-1047). Before, such a statement returned the current rows without an error.

- bd0bcfb: A replica, and a primary set to read-only, refuse `CREATE` and `DROP VIEW`, `REFRESH MATERIALIZED VIEW`, `CREATE` and `DROP SCHEMA`, `CREATE` and `DROP SEQUENCE`, and `CREATE MIGRATION`. They accepted these statements before, and a replica then differed from its primary.
- ea7ff18: Statements of a client with a login cost less: the check of the rights no longer copies the list of policies and writes no names into new strings (B-1020).
- 5c1e2ba: A `SELECT` by a unique key no longer waits for other clients that change rows of the same table. It could wait up to 150 ms and then read the whole table. This met every client with a login and every prepared statement. A prepared `SELECT ... WHERE key = $1` also takes the same short way now as one that is sent whole (B-1020).
- 3857495: A client that has locked a row with `SELECT … FOR UPDATE` no longer stands still for up to five seconds while others wait for that row. The others held the locks of the table, or all execution slots of the server, that the client needed to go on, and most of them then got the error `could not obtain row lock`. An `UPDATE` with constant values in a transaction now waits for a locked row too, instead of failing at its `COMMIT`. An `UPDATE` or `DELETE` of many rows gets its turn beside many clients that each lock one of them for a moment. (B-1022)
- ef663ec: A server that starts while its disk is busy no longer treats a fast disk as a slow one until its next start. It now takes the fastest of up to eight small writes, not the middle one of three. A virtual disk that calls itself a spinning disk also counts as fast if its writes are.
- 8eb8802: An `UPDATE` in a transaction that computes its values (`SET n = n + 1`) no longer changes rows that somebody else has inserted after the transaction began. A `SELECT` of the same transaction does not see them either. (B-1043)
- 153b197: After a failed write to the log, for example on a full disk, a checkpoint that was waiting at that moment could start a new log, and a client could be told that its lost row was saved. The checkpoint now ends with the error, the log takes no more writes until the next start, and every client that waits for the lost row gets the error (B-1046).
- 7d557e2: An open transaction no longer makes a checkpoint copy a whole table. This happened when the transaction had replaced or deleted a row written since the last checkpoint, and writers waited for the copy.
- 77de136: Three places looked at the text of a statement instead of its meaning, so a second space, a line break or a comment between two words changed what they did. In a cluster, equal reads at the same moment share one answer: a read with a function that makes a new value, such as `UUIDV7()` or `gen_random_uuid ()`, now runs for each caller, so two callers no longer get the same id (B-1054). An answer as NDJSON keeps the order of the statement also with `ORDER  BY` (B-1052). In a cluster, `DROP  INDEX` no longer makes the servers forget the table for one that joins later, and `DROP` with a line break before `TABLE` does (B-1053).
- fa02289: After a kill in the last step of a save, `/health` no longer answers 503 until the next save (B-1056). No rows were lost, but a load balancer took the server for a broken one. The start now finishes the interrupted step and writes a line into the log.
- b471012: Two `UPDATE`s that change different fields of the same node or edge at the same moment both keep their change. One of them could be lost although both were answered with OK. (B-1062)
- 35906d4: Fix the `quorum` commit policy on a replication primary reporting success without waiting for replicas. A write now waits for the configured quorum. If the quorum is not reached, the client gets the same `commit_uncertain` error as with `ack_n`, and the write stays committed on the primary (B-208).
- 45ca5cd: Fix `REVOKE` removing more than it names. `REVOKE INSERT` after `GRANT SELECT, INSERT` now leaves `SELECT`, and after `GRANT ALL` it leaves the other rights on the table. `REVOKE ALL` also removes single rights (B-290).
- 45ca5cd: Fix `WITH` queries being refused for users who have rights on single tables. A `WITH` query now needs the rights to the tables that it reads, like the same query with a subquery in `FROM` (B-435).
- ed2c239: `ORDER BY deep.n` sorts by the field `n` in the object `deep`, also under an output name and with `LIMIT` (B-525). It used to sort by nothing or by another field `n`, so an `UPDATE` or a `DELETE` with such a subquery and a `LIMIT` could change the wrong rows.
- 3b4739e: In a `JOIN`, `o.email` no longer shows the `email` of another table if the row of `o` has none (B-531). This also held for `WHERE`, so an `UPDATE`, a `DELETE` or an `ON CONFLICT DO UPDATE` with such a join in a subquery could change the wrong rows.
- 6c1788e: `ABS(a.n)` and `a.n + 1` read the field `n` of the table or alias `a`, also in documents that have a field `a` of their own (B-533). They used to read inside that field, in the select list and in `ORDER BY`.
- 343187a: A `COMMIT` no longer reads all rows in memory to look for conflicts when an old version of a changed row has already gone to the disk. With many clients, each `COMMIT` did that, one after the other.
- b0231c2: Use indexes inside of a transaction. Between `BEGIN` and `COMMIT`, every `SELECT`, `UPDATE` and `DELETE` with an indexed condition read the whole table. Now they use the index, also for rows that the transaction itself changed, and also while others change the same table. Serializable transactions still read the table.
- 181f9a2: An `INSERT` that leaves out a column, names the columns in another order or has `RETURNING` locks only its key and no longer the whole table. Many clients that insert into one table wait less for each other. The new counter `reddb_insert_table_locks_total` in `/metrics` says why an `INSERT` still locked its table.
- f73b3e4: An `INSERT` that the server could not write to its log no longer leaves rows behind: rows of a table `WITH EVENTS`, rows with `WITH EXPIRES AT`, and several points of a time series in one statement stayed visible until the next start, although the statement had returned an error. (B-933)
- f73b3e4: A time series refuses a `value` that is no number, also `NULL`. It stored 1 for it before, also for a `DECIMAL`, which is now stored as its number. A point that leaves `value` out still counts as 1. (B-983)
- 732899e: An `UPDATE` of one row that could not be written to the disk no longer keeps queries from the indexes of its table until the next restart, and old row versions are removed again.
- 078a28e: A change or a removal of a row by its id (`PATCH` and `DELETE` over HTTP, gRPC and MCP) does what `UPDATE` and `DELETE` do. Before, a removal after an `UPDATE` of the same row said that the row was deleted, and the row stayed. A change beside an open transaction was confirmed and then lost with its `COMMIT`. In a transaction, a `ROLLBACK` did not take these calls back. A call that meets an open transaction on its row gets a conflict error now, and can be sent again. After an `UPDATE`, the row is also found without a read of the whole table.
- 673d2d7: `UPDATE docs SET body.note = 'b'` changes the field `note` of a document and keeps the rest (B-1028). Before, the new value was stored in a second object, and `body` in every later answer showed only that object. The same is true for `ON CONFLICT DO UPDATE SET body.note = …`, for `UPDATE … FROM`, and for a `PATCH` by row ID with `{"fields": {"body": {…}}}`. If a document has a field `body` of its own, write `body.body.note` for a field in it. `SET body._ttl`, `body._ttl_ms` and `body._expires_at` are refused: write `SET _ttl = …` to set how long a document lives.
- d71dfb0: The commit of a transaction no longer looks through all rows in memory of the tables it wrote when nobody else changed the same rows.
- 9e91a46: An `UPDATE` that computes a value from itself (`SET n = n + 1`) works more than once on a node or an edge of a graph that keeps old versions. Before, every such `UPDATE` after the first change of the node was refused with "serialization conflict".
- 0413b58: Small transactions no longer count all rows that were changed since the last checkpoint every few milliseconds.
- 7322bd1: The clients refuse a connection they can't encrypt when encryption is asked for.
- b575ed9: One read that the disk does not answer now fails only its statement. Before, every later read of that table or index failed until a restart. A checkpoint asks the disk again, for up to 0.4 seconds. Before, the server saved nothing more until a restart.
- cf99e44: Reads and writes no longer wait for one another to count the memory in use, so more connections make better use of more processor cores.
- d39d29d: `UPDATE`, `DELETE` and `INSERT` accept a table whose name ends in `red`, for example `UPDATE shared SET n = shared.n + 1`. Before, the answer was "system schema is read-only".
- a8d5efc: A server killed during a checkpoint starts again when the checkpoint had taken pages at the end of the file and given them back.
- b156403: `PATCH /collections/{name}/entities/{rid}` with `{"fields": {...}}` on a document changes these fields and no longer also stores a field named `fields`. To remove such a field from a document, send `{"fields": null}`.
- 64ae0fe: Views are still there after a restart. Until now the server forgot every view that is not a materialized one, and it had to be created again. Replicas get them too. A replica and a read-only server refuse `CREATE VIEW` and `DROP VIEW`.
- c1c3263: The first save after a large load is faster. A save that copies a whole table wrote its index entries in hundreds of small steps, each with its own waits for the disk.

## 1.62.29

### Patch Changes

- c829df2: A repeated `SELECT` and a definition change at the same moment, such as `CREATE TABLE`, `ALTER TABLE` or `DROP TABLE`, could wait for each other for good. The server then answered nothing until a restart, on a replica also `/health`. This happened easily: an application that repeats its reads while a migration runs is enough, also if the migration changes other tables. The read now asks for the definitions without holding the stored answers.
- f3a75e9: In a database that is a single file without pages, a transaction no longer takes back definitions of other sessions. If the program was killed soon after the `COMMIT` of a transaction that had written the first row of a new collection, a table or a column that another session had made in the meantime could be missing after the next start. (B-1015)
- 21233fb: The server says so in its log when the file of the write-ahead log ends before its last write does, for example after a copy that stopped early. The warning has the number of missing bytes and says that this write can have been confirmed. The server still starts, without the rest of the write. (B-1017)
- 25ed6eb: An `UPDATE` of one row by its key now looks for a newer change before it writes, also when the row was on disk and not yet in memory. Before, it could overwrite a change by row id, such as `PATCH`, that was made at the same moment. (B-1019)
- 6763570: Queries with an index on a time series find every point again. On a server that keeps all rows in memory, as a primary and its replicas do, an index on the metric, the time or the value had no entries for points stored before `CREATE INDEX`. After a restart, an index on any column of a time series lacked the older points, and on a replica it lacked new ones. A query such as `WHERE metric = 'cpu'` left these points out. The points themselves were never lost, and the indexes are complete after the next start. (B-1032)
- 60d835c: `CREATE TREE` works in a new database file that a client library makes. Until now it failed with "invalid physical metadata JSON". (B-1033)
- d48e593: A database that is a single file without pages no longer loses a definition when its log is full. A new table, a new column or a dropped table that arrived at that moment was missing in the file, and if the program was killed before the next change of a definition, it was gone after the next start. (B-1038)
- bab20c3: `ALTER TABLE … ADD COLUMN … NOT NULL` without a `DEFAULT` is now an error when the table has rows, because they have no value for the new column. The error names the number of these rows. Before, the statement was accepted. Over the PostgreSQL protocol this error and the one of `SET NOT NULL` have the code `23502`. (B-1040)
- de02de1: `ORDER BY column LIMIT n` now reads only the first or last part of a `BTREE` index on that column, instead of the whole table. This also works with `OFFSET` and with conditions on other columns. In a table with 100,000 rows, the ten newest rows take 0.08 ms instead of 122 ms. If a row without a value comes before all others, as with `DESC`, or if hardly any row meets the conditions, the server reads the table as before. (B-691)
- d87d220: `DROP`, `TRUNCATE` and `ALTER TABLE` beside writes to the same collection could stop the whole server for good. Then no write to any collection got an answer any more, and only a restart helped. It happened with SQL alone (`DROP KV` beside `KV PUT` and `DELETE`), and with writes over HTTP and gRPC to a document or a table. All of them now take their locks in one order. (B-868)
- ebbdcab: On a primary, new rows of an `INSERT`, points, nodes, edges, vectors, documents and removed rows now reach the disk together with their records for the replicas, in one write. A crash keeps both or neither, and the statement waits for the disk once instead of twice. (B-886)
- da01df4: A `BTREE` index now has an entry for every row, also for rows without a value in the indexed column. Until now such rows were left out. A query could then miss them, for example with `WHERE n IS NULL`, `ORDER BY n`, or with an index on several columns of which one has no value. An `UPDATE` or `DELETE` with such a condition missed them too.

  Queries for rows without a value now use the index, which makes them much faster in large tables. A checkpoint takes a little longer if many rows have no value in the column.

  Existing indexes are not rebuilt. The server uses them where they are complete and reads the table where they are not. To get the full speed for an old index with missing rows, drop it and create it again. (B-913)

- 4354f24: A killed primary that was writing to a `SKETCH`, an `HLL` or a `FILTER` starts again, and their changes count once. A `FILTER` that refuses an element because it is full keeps all the others. (B-974, B-975, B-981)
- cfb1945: A server that stops during `TREE INSERT`, `TREE MOVE`, `TREE DELETE`, `TREE REBALANCE`, `CREATE TREE` or `DROP TREE` no longer leaves a part of the command, on replicas too. Clients that change the same tree at the same time wait for each other. Two clients that create the same tree at the same time no longer both get it. In a tree that a crash has broken before, `TREE MOVE` puts a node without a parent back, `TREE DELETE` removes it, and the other commands work again. (B-996)
- adb3a50: `ALTER TABLE … ALTER COLUMN … SET NOT NULL` is now an error when rows have no value in the column. The error names the number of these rows. Before, the statement was accepted and the rows stayed without a value. A column that already is `NOT NULL` stays as it is. (B-999)
- 3dc95eb: An `UPDATE`, `INSERT` or `SELECT` of one row by its key is now as fast with parameters (`$1`) or as a prepared statement as over RedWire with parameters. This covers HTTP, PostgreSQL drivers, and prepared statements over gRPC, RedWire and stdio. An `UPDATE` with its values in the text, such as `SET n = 5 WHERE id = 7`, is as fast. (B-977)
- c679efe: On a primary, an `UPDATE` of one row by its primary key now takes the same short way as on a single server. It no longer goes through the full planner. The row and the record for the replicas still reach the disk in one write. (B-942)

## 1.62.28

### Patch Changes

- e285484: This patch updates access rules, queries, searches and remote storage.
- 2d53358: A tree that is made between `BEGIN` and `COMMIT` no longer disappears when the server is killed. Until now another transaction that was open at the same time could write older definitions with its `COMMIT`, if it had changed or made a tree, or written the first row of a new collection. If the server was then killed before its next checkpoint, the tree was missing after the start, although its `COMMIT` had been confirmed. (B-1006)
- 1bef32e: An open transaction no longer slows down the queries of other connections. Until now a single `BEGIN` without a `COMMIT`, even one that only read, made nearly every other query wait up to 150 ms and then read the whole table, because it could have changed any table. Now it counts only for the tables it has changed, and nobody waits for a transaction that has already been open for longer than that.
- 8a31c8d: An `INSERT` of several rows by a user who is logged in no longer locks the table while it waits for the disk. Such statements now share their disk writes when they run at the same time.
- 8a31c8d: An `INSERT` by a user who is logged in locks only its own primary keys, also with several rows. It no longer waits until running `UPDATE`s of other rows are on disk.
- 8a31c8d: After the first save of a table, an `INSERT` of one row with a new primary key no longer waits until running `UPDATE`s of other rows are on disk.
- 8a31c8d: After the first save of a table, reading a row by its key no longer reads the whole table while an `UPDATE` of this row waits for the disk.
- 15bb897: `TRUNCATE`, `DROP` of a table, any other collection, a branch or a tag, and `ALTER TABLE … DROP COLUMN` are now errors between `BEGIN` and `COMMIT`. Before, they removed the data at once, and a `ROLLBACK` didn't bring it back. Run them outside the transaction, or use `DELETE FROM`. `TRUNCATE QUEUE` still works in a transaction, and a `ROLLBACK` undoes it.
- 904a4cd: A server with replicas refuses new rows, updates and indexes at 85% of its memory limit, instead of being ended by the system without a message. Reads, `DELETE`, `TRUNCATE`, `DROP` and `VACUUM` still work; a `DELETE` of so many rows that it doesn't fit into the rest is refused with the number that fits, and new rows are accepted again when there is memory. The log also warns when the next start may need more memory than the limit allows. `VACUUM` on such a server needs much less memory of its own and is faster (B-880).
- 28f07b8: `CREATE INDEX` is refused when the table already has an index with that name. Before, the new index replaced the old one without an error: a `UNIQUE` index could disappear, and the table took duplicates from then on. To change an index, drop it first. `IF NOT EXISTS` still keeps the old index (B-883).
- bc0b59f: A one-row `UPDATE` by key and a one-row `INSERT`, sent with parameters, take the short way through the server also with a login and while another connection has a transaction open. Before, each of these sent every such write through the full executor. On a primary, an `UPDATE` still goes through the full executor. The rights of the caller are checked on every execution (B-888).

  The change event of such an `UPDATE` now names the same row number as every other `UPDATE` (B-888).

- 441ef47: A server with a memory limit (cgroup v2) no longer counts file pages that the kernel can give back as its own memory. Before, reading data larger than the limit looked like memory pressure, and the server made its own caches smaller although it had free memory (B-893).
- e7479f3: The server writes its messages to stderr while it opens the database. They were lost before, for example a warning about the file system (B-896).
- 5e288cf: `QUEUE POP` takes about the same time with many waiting messages as with few. It listed every waiting message for each command, and the next `QUEUE PUSH` had to find the ends of the queue again. `QUEUE POP … COUNT n` is now one write instead of `n`, and a `QUEUE PUSH` into a queue with `MAX_SIZE` counts the messages only near the limit (B-900).

  A `QUEUE READ` at the same moment can no longer get the message that a `QUEUE POP` takes (B-900).

  In a queue with more waiting messages than the server keeps in memory (262,144 by default), new messages no longer come before older ones (B-900).

- bef6ac0: A server starts again after a very large commit. A transaction with more than 1,000,000 statements that write, or one `INSERT` with more than 256 MB of rows, was confirmed and stored in the write-ahead log. After a crash the server then refused to start, with `implausible main WAL action count` or `implausible main WAL payload length`, because it accepted less when reading the log than when writing it. It now reads everything it has written, and a folder that could not be opened for this reason opens again with all its rows. If the log really is damaged, the error now names the position in the log. (B-904)
- 885db83: A checkpoint that copies a whole table no longer keeps a second copy of all its changed rows in memory. A fast load could end the server on a machine with little memory.
- 5e288cf: `QUEUE READ` finds a message that is due behind delayed ones. It looked only at the first messages of the queue: with `COUNT 1`, two delayed messages at the front made it answer "empty" until they were due (B-907).
- bef6ac0: The server starts again after a power cut in the middle of a write. A disk can store the parts of a write in any order, so a power cut can leave a gap in the last write to the write-ahead log. Nobody was told that this write is stored, but the server took the gap for damage and refused to start, for example with `WAL record checksum mismatch`. It now drops this one write and starts with everything it has confirmed. (B-909)

  A power cut while a checkpoint empties the log could stop the next start too, with `non-zero bytes found past preallocated WAL zero tail`: the disk can get the emptied first block before the new length of the file. The log is now cut to nothing and gets a new header, and a log file without a header is an empty log.

  The other way round, some damage was taken for the end of the log: with a damaged length in a record, the server started without the confirmed writes behind it. It now refuses to start, leaves the log as it is, and names the position in the log. (B-910)

  To tell these cases apart, each write to the log begins with a mark of 33 bytes. Going back to an older version works: it reads the marks and skips them.

- 0cf1346: Indexes and unique keys stay right when transactions that change the same rows are rolled back. Until now, a row could be missing from an index after a `ROLLBACK` until the next restart, and a unique key could be stored twice: during the `ROLLBACK`, or while the transaction that had deleted or changed the key was still open. Another connection that wants the key of an open transaction now gets a serialization conflict (`40001`) and can try again.
- a0b9b54: The server starts again when a killed process is followed by a power cut. If a process was killed between the write of a large `INSERT` and its flush, the next start read those rows but did not flush them. A power cut after the next confirmed rows could then leave a gap in the log, and the server refused to start. The server now flushes the log once when it opens it. After a failed flush of the data file it also accepts no more writes until it is started again.
- b3acd78: The PostgreSQL port answers a broken rule with the code of PostgreSQL: `23505` also for a unique index, `23502` for a missing value and `23514` for a `CHECK`. Until now these came back as `XX000`, an internal error.
- ceabcc8: A range read through an index no longer slows down with every deleted row after a restart (B-931). The restart gives stored versions of deleted rows an index entry again, and the read went through the whole table once for each of them. It now does so at most once for all of them, or a few times under a `LIMIT`.
- 548d4cc: A node that is created together with edges to other nodes (`links.nodes` over HTTP, gRPC and in the bulk call) now sends these edges to the replicas. Before, a connected replica got only the node, and graph queries on it missed the edges. The node and its edges are also stored together now: all of them or none. A replica that already misses edges gets them only with a new copy of the primary: stop it, delete its data folder and start it again (B-932).
- 65b870a: `GROUP BY` uses the column again when an aggregate in the `SELECT` list has the same name. `SELECT MIN(id) AS id FROM t GROUP BY id HAVING COUNT(*) > 0` put all rows into one group, because `id` was taken for the aggregate. The same query without `HAVING` was right. (B-939)
- dde3076: The searches over HTTP, gRPC and MCP no longer return rows of transactions that are still open or were rolled back (B-945). They now see the same rows as a search in SQL. A search also looks further when some of the best rows are of a transaction that is still open, so it returns as many rows as it was asked for.
- 251d6d3: `DELETE` and `UPDATE` refuse a computed value next to text that its type cannot hold, such as `COALESCE(n, 0) <> 'abc'` or `ABS(n) NOT IN ('abc')` (B-958). Before, such a condition was true for every row. With a second table, as in `DELETE ... USING`, `UPDATE ... FROM` and `MERGE`, `NOT IN` with such text is refused too, also next to a plain column.
- 8f52c83: When many clients load large `INSERT`s at once, the changed rows between two checkpoints no longer pass what a checkpoint can write as changes. Then it copied the whole table, with every writer waiting. An `INSERT` without room now also waits for the rows that other running `INSERT`s have announced.
- 6cf35ba: A materialized view can be refreshed after an `ALTER TABLE` on it, such as `ENABLE ROW LEVEL SECURITY` or `ADD COLUMN`. Before, every later `REFRESH`, also a scheduled one, was refused with "has the name of a collection that existed first", so the view kept its old rows. A view that is already in this state is refreshed again after the update, unless somebody wrote rows into it. That one needs `DROP MATERIALIZED VIEW`, `DROP TABLE` and `CREATE MATERIALIZED VIEW` (B-972).

  The same happened from the second `REFRESH` after a `DROP TABLE` on a materialized view.

- 5d139a1: `INSERT INTO <graph> EDGE` finds nodes by their label again after the restart of a primary. It was refused with "no graph node with label" for every node written before the restart.
- 44631d6: A `FANOUT` queue no longer keeps records of single confirmations that a consumer group doesn't need any more. Some of them stayed in the store after a restart, a `NACK`, a `POP` or a transaction with a push, until their message was removed (B-986).
- 8f12892: `JOIN (SELECT ...) AS name` works, with every kind of join. Before, it was a syntax error. A SELECT that reads the other side of the join still takes `LATERAL`.
- 6a52a7d: A mistake in a statement about a view, schema, sequence, policy, foreign server, foreign table or savepoint now tells the reason to every client, for example "view v already exists". Before, RedWire and PostgreSQL clients only read "internal error; see the server log", and HTTP answered 500. HTTP now answers 400 or 404, and the PostgreSQL port gives the same codes as PostgreSQL, such as 42P06 for a schema that already exists.
- 8952a19: The start of a primary needs less memory: the rows of the log take no more room than in the server that was stopped, and the memory for the scan of a table is no longer reserved twice.
- c628031: In a cluster, a prepared read by key over the PostgreSQL port finds rows that only other servers have. It used to answer with no row.
- 23d6a7a: Writes no longer wait an extra quarter of a second when a statement has to start a checkpoint because memory is short. Writes of tables with a foreign key or with versions, and key/value writes inside a transaction, no longer wait up to five seconds beside a checkpoint.
- ea10e31: An `UPDATE` by key stays fast after more than two million rows of a table were updated. Before, the server could read the whole table for each row it changed.
- 2f66ad5: `VACUUM` could stop the server while the background cleanup read the same table. A vector search or a graph query at the same time could miss rows or read some twice. When a running query keeps `VACUUM` from giving memory back, its answer now says so.
- e285484: In `VECTOR SEARCH … WHERE`, `<>` and `NOT IN` no longer match entries without the key.
- 8f12892: A window function in the select list of a `JOIN` is an error now. Before, it was `NULL` in every row. Write the `JOIN` in `FROM (SELECT ... JOIN ...) AS q` and the window function in the `SELECT` around it.

## 1.62.27

### Patch Changes

- 9f23ef8: Add an opt-in factual ASK review that can cite additional read-only queries and trace each added source to the original question.

  Use `ASK '...' EFFORT LOW` through `EFFORT XXHIGH` to choose a plan budget under the server's step limit. Factual answers report the effective budget and steps used.

  Add an optional `BUDGET` in USD for estimated per-turn model spending, independent of `EFFORT` or `STEPS`. Budgeted answers report the limit and cumulative estimate.

- 3d5b419: Fix `SEARCH CONTEXT` leaving out connected graph nodes when nodes or edges were stored on disk. Graph expansion now finds the same nodes on disk as in memory (B-182).
- 6efe57e: With automatic memory tuning, increasing the memory budget past 4 or 16 GiB preserves the space available for new rows. Query buffers and the page cache grow more gradually near those thresholds. The total memory budget and the serverless defaults stay the same.
- fa299d6: A graph insert in an open or rolled-back transaction no longer makes every checkpoint copy all tables. Until now, writers of every table waited for these copies, after a `ROLLBACK` even until the next restart. Only the tables that refer to the open graph record are copied (B-199).
- cc84e1b: `INSERT INTO <graph> EDGE` finds a node by its label again after a checkpoint and after a restart. Before, it was refused with "no graph node with label", and only the number of the node (`rid`) worked. After a restart, the first edge that uses a label reads the nodes of the graph once (B-206).

  An edge no longer accepts the label of a node that was rolled back or that another transaction has not committed yet. Before, inserting such a node again made its label "ambiguous" (B-732).

- 9f8998f: `INSERT`, `UPDATE`, `DELETE` and every other write to a view are refused with a clear error (B-266). An `INSERT` used to answer that the row was stored, in a hidden collection that no `SELECT` shows, and a write to a materialized view was lost at its next refresh.
- 88d7e61: Several document `INSERT`s with the same unique key at the same time no longer fail with `serialization conflict`. A later one waits for the commit of the first and then follows `ON CONFLICT`, or reports the duplicate key. A key that an open `BEGIN` holds is still refused at once.
- 9f8998f: An advisory lock (`PG_ADVISORY_LOCK`, `PG_TRY_ADVISORY_LOCK`) ends when its RedWire, PostgreSQL or embedded connection closes (B-305). It used to stay until the server stopped, or passed to the next connection with the same number. A statement that waits for a lock now stops when it is cancelled, when its client leaves or when its time limit is reached.
- f508432: Fix SELECT over a view. RedDB ran the view and ignored most of the outer statement without an error: `SELECT COUNT(*) FROM v`, `GROUP BY`, `ORDER BY`, `DISTINCT` and a shorter column list returned the rows of the view instead, and `INSERT ... SELECT` stored them. Most joins with a view gave wrong rows, and a `DELETE` with such a join could remove every row. A view now works like a table with the same rows, also when it groups, joins or reads another view. A `WHERE` on a column that the view renames or computes uses that column. `UPDATE` and `ON CONFLICT` accept a view in a subquery again.

  In `FROM (SELECT ...)`, `ORDER BY` can now use a name from the outer select list, window functions see all rows before `LIMIT`, and the nested `SELECT` can use `EXISTS`.

  Fix `WHERE rid = n` on a subquery or a `WITH`: `SELECT ... FROM (SELECT ...) AS t WHERE rid = n` gave no row.

- 7bb5efe: A primary can be restored to a time between two backups (B-370). It stores its log next to the backups now (B-812). Before, the log went to a `wal` folder where the server was started, or to the top of the bucket, where two databases could overwrite each other's log.
- 0e5cd48: A statement that is refused for missing rights now has the gRPC status `PERMISSION_DENIED`. Before, it was `INTERNAL` (B-395).
- 0e5cd48: With `--auth` alone, the first start now creates the administrator from `REDDB_USERNAME` and `REDDB_PASSWORD`. Before, the server ignored both without a message. A database that was first started with `--auth` can later be started with `--require-auth` (B-415).
- a745ae2: An `UPDATE` or `DELETE` that a primary was running when it crashed could stay on the primary and never reach its replicas. For tables with event subscriptions, and for documents, it could be the other way round: the replicas had a change that the primary had lost. A primary now saves a change and what it sends to its replicas in one step. The same holds for queues: `PUSH`, `POP`, `READ`, `ACK`, `NACK`, `MOVE` and changes of queue settings and groups. A crash during `QUEUE MOVE` no longer leaves a message in both queues.
- 2fe0545: An index on a column or document field whose name is a SQL keyword, such as `level`, `key`, `path` or `data`, works without quotes: `CREATE UNIQUE INDEX i ON logs (level)`. Before, `UNIQUE` stored duplicates without an error, and no query used the index (B-500). If a table doesn't declare the column, `CREATE INDEX` now asks for the name in double quotes.

  Such an index of an older version is built again when the database starts for the first time. If the table or collection has duplicates by now, the index stays as it was, `red.indices` shows it with `requires_rebuild`, and the log names two of the rows. Delete one of them and start the server again.

  An old index on a name inside an object, such as `meta.level`, gave right answers, but queries did not use it. Create it again to make them faster.

- f072a29: Fix new replicas that could not start when the primary had more than a few megabytes of rows. The replica now fetches the first copy in pieces and checks it, and the primary needs much less memory while it sends it. Upgrade the primary and the replica, then `REDDB_GRPC_MAX_MESSAGE_BYTES` is no longer needed for a new replica. With an older version on one side, the first copy still has to fit in one message.
- 55d4e51: Fix documents that were saved with `storage.binary_document_body = false`: their fields can be used by name again. Before, `SELECT` returned NULL for them, and an `UPDATE` or `DELETE` with a condition such as `org NOT IN (...)` or `org IS NULL` changed every document. An event subscription with a condition on such a field missed them too. The setting is on by default, so only databases where it was turned off were affected. The documents don't have to be saved again.
- 0e5cd48: Fix `MIN` and `MAX` over a `JOIN` being refused in some forms of the query: with an expression as argument, with `HAVING` or `FILTER`, and for users with limited rights when a table has a masked column (B-549).
- 50bb533: `/health` and `/ready` no longer answer 503 after `POST /export`. Before, they did until the next checkpoint, although reads and writes worked. (B-556)
- f072a29: Fix a replica with single-file storage (`embedded`) that never switched to its new copy and kept showing old rows (B-566). If a new copy can't be opened, a replica now goes back to its previous database, writes the reason to the log and fetches another copy. With `REDDB_WAL_LANES` above 1, all logs of the old database leave with it.
- b0fce9c: `SUM` over whole numbers of a hypertable stays a whole number after a checkpoint. Since v1.62.20 it became a `FLOAT` once the rows were in a sealed column block, so a calculation with it could give another result, for example `67.5` instead of `67`. Databases of older versions open as before, and older versions can open the files of this one. For a hypertable that an older version has packed, `SUM` keeps the old type at first. The first one makes the server read the rows once in the background, about four seconds for one million rows, and then the type is right. (B-588)
- 78ae29b: With `RED_LEASE_REQUIRED=true` and `RED_SERVERLESS_WAL_ARCHIVE=true`, a server that crashed starts again with all confirmed rows of its own disk. Before, every restart loaded the remote copy into a temporary folder and ignored the data folder, so the rows of the last seconds were missing. After a second crash, the newest rows were only in a folder `reddb-ephemeral-…` in the temporary folder of the system. Now the server uses its local files, unless another server has claimed the store since. In that case it moves them to a folder next to the data and loads the remote copy into the data folder. A line on standard error says which of the two was used and how old the remote copy is, and names the folders of earlier starts that can still hold newer rows. (B-604)
- 2fefea7: `ROLLBACK` now undoes tree commands. Before, `TREE INSERT`, `TREE DELETE`, `TREE MOVE` or `TREE REBALANCE` followed by a `ROLLBACK` removed the links between existing nodes, `TREE DELETE` also lost the node, and a tree stayed gone after `DROP TREE`. Other connections see the changes of a transaction only after its `COMMIT`, and a crash before the `COMMIT` leaves the tree as it was.

  `DELETE` of nodes and edges works in a transaction too. It was refused before.

- b0643ff: `INSERT INTO … KV` keeps one value for each key when several connections write the same new key at the same moment. Before, the key could be stored twice, and an older value could come back after `KV DELETE`. An `INSERT` of one pair now replaces the value of a key that exists, as `KV PUT` and an `INSERT` of several pairs do. `KV PUT`, `INSERT` and `KV DELETE` also remove the extra values of keys that were stored twice before the update. `COMMIT` now reports a serialization conflict when another connection wrote the same new key since `BEGIN`; before, both values were stored.
- 689014f: A primary no longer searches its stored settings for the timeline number at every commit (B-696). The search went through one entry per table and policy and held up the other writers. The number can't change while a primary runs, so it is now read once at the start.
- 3470c89: Insert batches need less CPU: the server searched the whole text of every statement about a dozen times for single words, byte by byte (B-697). The searches now jump from one possible first letter to the next, and those that can't find anything in a write are gone. What the slow log hides doesn't change.
- 6178f0b: Documents: a condition with two limits on a number (`score >= 300 AND score < 310`) is faster without an index when the numbers are larger than 255. The server read most documents completely to return a few. The answers are the same.
- 5eb09f6: Rows of a `SELECT` that names its columns are built faster: all rows of an answer share one list of names (B-725).
- fbd8687: A calculation whose result is too large or too small for its type is an error now ("numeric overflow"), as in PostgreSQL (B-744). `UPDATE t SET a = a + 1` stored the largest number, 9223372036854775807, instead. The same is true for `-`, `*`, a minus sign in front, `CAST` from `FLOAT`, and `ORDER BY a + 1`. **Such statements fail now and change nothing. Values that were stored before stay as they are.**

  Two results of `CAST` changed, so that every place gives the same one:

  - `WHERE CAST(2.9 AS INTEGER) = 2` was an error. It is true now, as in `SELECT`.
  - `SELECT CAST(2.9 AS BIGINT)` gave `NULL`. It gives 2 now, like `CAST(2.9 AS INTEGER)`.

  `SUM(a) OVER (…)` above the largest whole number is a decimal number now, like `SUM(a)`. Before, it stopped at the largest number.

- 867fd5d: A restore stops with an error if the newest backup or the end of the replication log is missing (B-802). Before, it restored older data and reported success. `red pitr-restore --allow-incomplete`, `"allow_incomplete": true` in `POST /admin/restore` and `RED_RESTORE_INCOMPLETE=true` at the start of a server restore what is left, with a warning. Backups without a description of the newest one can still be restored, also with a warning.
- 021ea25: An `INSERT` of one row no longer stores a second row with the same primary key when an `UPDATE` replaces the existing row at the same moment. It now waits for that `UPDATE` and is refused with the duplicate key error.
- d52a15b: `SELECT CURRENT_USER`, `SESSION_USER`, `CURRENT_ROLE`, `CURRENT_TENANT` and `USER` return one value also without parentheses. Before, they returned one row for each stored record that the user can read.
- 7385ff0: A planned stop no longer copies a whole table because a statement still reads it (B-810). Such a stop could take minutes. Now it waits a few seconds for the reader, then leaves the table's last changes in the log. The next start applies them. A server that sends its data file to a remote backend still copies the table, because that file must be complete. Once the final save has begun, the server also refuses new writes instead of accepting them until it exits.
- b6e1968: A `SELECT` of rows near a point or in an area, on a column with an H3 index, loads only the rows that the index finds. Before, it read the whole table.
- f508432: A `SELECT` with a window function returns its rows again when `WHERE`, `PARTITION BY` or the window's `ORDER BY` uses a column that the statement does not select. It returned no rows or wrong numbers.
- f508432: `LIMIT` and `OFFSET` now come after a window function. `ROW_NUMBER()`, `RANK()` and the others see every row that `WHERE` keeps, not only the rows that are returned.
- ff80a15: A server that starts with an empty data folder takes the newest state from its remote store (B-816). Before, it took the newest online backup, even if the file from the last checkpoint or stop had newer rows. Those rows were missing without an error. If the two come from different databases, the server now stops with an error.
- cad6478: Look up the index for an equality condition once per statement instead of up to three times.
- 722204f: A `DELETE` or another statement with `$secret` in its condition could block for good when another client wrote to the same table at that moment, and every later statement on that table waited too. A statement now looks its secrets up once, before it reads a row, and writes one entry to the audit log. If the lookup fails, the statement fails and changes nothing.

  `EMBED()` with a constant text asks the AI provider once for each statement and no longer keeps rows locked while it waits.

  On large tables, and for clients that use RedWire, a condition with `$secret` no longer misses rows.

- cb8e551: A replica no longer copies the whole database from its primary again and again when it cannot use the copy. If the copy needs a newer version of RedDB, the replica now stops after the first piece, keeps answering with the rows that it has, and reports `update_required` in `/replication/status` and once in its log. After other failures it waits longer each time, up to one hour, and deletes the unusable copy. (B-845)
- 766c8e0: A `QUEUE PUSH` could stop the whole server when other clients read from the same queue at that moment. The same fault could give two messages the same place in the queue, so that their order was wrong and a group of a `FANOUT` queue could miss one of them. Each place is now given out once.
- 6c5d470: A consumer group of a `FANOUT` queue no longer misses new messages:

  - after `QUEUE POP` or the `TTL` had removed the messages that the group had finished, also after a restart. This works for existing databases too;
  - when a transaction, or an event of a table, pushed a message and the group acknowledged later messages before the `COMMIT`;
  - when a transaction took a message with `QUEUE POP` and ended with `ROLLBACK`;
  - after `QUEUE LPUSH`. If a group has already finished a message, the new message goes behind the others instead of in front of them.

  A read at the moment of a `COMMIT` can no longer hide the committed messages from later reads, in every kind of queue.

- 79fb0dd: After a rolled back `INSERT`, a range on a `BTREE` index could read the whole table until the next checkpoint: the cleanup removed the row and left its index entry (B-850). The entry now goes with the row, and the range keeps using the index.
- 4f2b835: A `DELETE` between `BEGIN` and `COMMIT` now sends its events to the queue of a table `WITH EVENTS`. It sent none before. As for `INSERT` and `UPDATE`, they arrive with the `COMMIT`, and a `ROLLBACK` sends nothing.
- 0c03937: `EXISTS` and single-value subqueries now work over views and document collections, and for each document of a collection. They were refused before with "requires a declared inner table", "unknown column" or "not found". A name that both the document and the outer row can have is still refused: write its table first.
- 63397c7: Stopping a cluster node inside a running process now also ends the replication batches that wait for another batch or for a snapshot. They could keep its database file open for up to five more seconds, so opening the file again failed with "Database is locked".
- 2fba3a5: A server with a writer lease keeps accepting writes when a request to the remote store fails (B-865). It tries again until its lease ends. Before, one failed request made it read-only until a restart. It still stops at once when another server has the lease.
- ffbca05: The change log (`/changes`, and what embeds and moderates new rows) gets the `INSERT`s and `UPDATE`s of a transaction with its `COMMIT`. They were in it at once, and stayed after a `ROLLBACK`.
- e71930a: `DELETE FROM docs d USING orders o WHERE id = o.id` deleted every document of `docs` if the collection had an `ALTER TABLE` before. A name without its table is now refused as ambiguous when it can be a field of the documents. With the name of the table, as in `d.id = o.id`, the statement now works, and so do `UPDATE … FROM` and documents as the source of a `MERGE`.
- a4b1710: Changing or deleting one row by its ID, over HTTP, gRPC or a client, now sends its event to the queue of a table `WITH EVENTS`. Only the SQL statements did.
- 9fb70bc: When several clients load many rows at once, a checkpoint copies a whole table less often. A large `INSERT` now makes sure that its rows have room beside those of the other clients, and waits for the running checkpoint if they have none (B-969).
- 5f3de91: Fixed a deadlock that could stop writes when a background checkpoint was preparing changes while another checkpoint published them.
- 9cf88d0: Fixed updates of a large table with several indexes: a checkpoint could copy the whole table and hold its writers for as long as that took.
- e32a3ce: Fixed a server that stopped answering when a table was created or dropped while a checkpoint was preparing large rows.
- 9fb70bc: A user of a tenant drops, empties or alters only collections that are recorded for that tenant, and `HYPERTABLE_SWEEP_ALL_EXPIRED` sweeps only those. For any other collection, an administrator without a tenant can allow it with an access policy that names the collection.
- ff0d534: Commands no longer report success when they did nothing. `red insert`, `red get` and `red delete` need `--path` or `--bind` (B-642). `red status` asks the server that `--bind` names (B-643). `red auth` creates and lists users and logs in on a running server, and an unknown subcommand of `red auth` or `red admin` fails (B-278). `red admin cache` accepts the options of `sweep` and `compare-and-set` (B-677).
- e32a3ce: Fixed `POST /checkpoint` failing with "invalid page ownership epoch" while another checkpoint was preparing large rows.
- 8857344: `GROUP BY` on one column with integer conditions in `WHERE`, such as `amount >= 100`, now reads only the columns it needs. A repeated query uses the same column cache as the query without `WHERE`. When several connections ask at once, only one of them builds that cache, and it reads only the columns that the cache keeps.
- b3d7204: Fix full reads that missed a row while another session changed it, or returned rows twice while the collection closed a memory segment. A long full read no longer holds up other writers of the collection when a segment is closed.
- b6e1968: `COUNT(*)` and other aggregates of the rows near a point or in an area are faster. They read only the point of each row, and find rows of one page with one search. With an H3 index, this now also holds for tables and not only for documents.
- b6e1968: `SEARCH SPATIAL NEAREST` on a column with an H3 index reads each row once, and only from the cells that can hold one of the nearest rows. Before, it read all rows of a wider ring twice.
- b6e1968: Statements for rows near a point or in a box, on a column with an H3 index, read only the cells that touch the circle or box. For 5 km at resolution 7 that is about 25 cells instead of 91.
- 9fb70bc: A `GRANT` on a table also counts for `/collections/<name>/rows`, `/bulk/rows` and the other HTTP requests that read or change its data.
- d3c0390: Updating and deleting rows saves faster: the changed entries of an index page are written together, and rows next to each other are removed together.
- d3c0390: Saving changed index entries reads fewer pages. A new entry no longer reads the neighbouring index page, and a removed entry no longer reads its own page three times.
- 233f420: A `SELECT` that finds its rows through a `BTREE` index reads each of them once. For `>= AND <`, `=` and `LIKE 'x%'` it read them twice.
- d3c0390: A page of a table or an index reuses the room of removed and replaced entries before it splits, so files grow less when rows change. Saving a changed row that became longer writes its page once instead of twice.
- 037bf49: A view that is a `JOIN`, joined again inside a subquery, gives its rows (B-906). Before, `IN (SELECT ... JOIN view ...)` found nothing when the view wrote its columns without `AS`.
- 8d10a7c: A JSON parameter `2.0` stays a float. `SELECT n / $1` with `n = 5` and `2.0` returned 2 instead of 2.5 over HTTP, MCP, JSON-RPC and prepared gRPC statements. Whole-number columns, `LIMIT` and `OFFSET` still accept `2.0`.
- b467e6c: Looking up a key of a key/value collection on disk no longer copies whole 16 KB pages of the key index. In our measurements `KV GET` takes about 25% less time, and `INSERT INTO ... KV` with new keys about 10% less.
- a7e739b: Inserts and key lookups now keep using the primary key index when a load exceeds one million rows, including after crash recovery. This also applies to `UNIQUE` indexes created with `USING HASH`. An insert can still wait for a checkpoint. With three million rows and a 512 MiB memory budget, we measured waits of up to 25 seconds.
- 8d10a7c: `LIKE` now reads a backslash as `ILIKE` and PostgreSQL do: it takes the next character as it is. `note LIKE '50\%'` finds `50%`. Before, it found `50\` followed by any text. To search for a backslash, write `\\\\` in SQL text, or `\\` in a parameter.
- 9fb70bc: The limit per caller (`RED_MAX_QPS_PER_CALLER`) counts requests over HTTP, gRPC, PostgreSQL and RedWire. Health probes, traffic between servers, and `COMMIT` or `ROLLBACK` never wait for it.
- 893e9ee: `red server` with port 0 names the port that each listener got, in the log and in the list of listeners (B-844).
- 9fb70bc: On a server with users where the login is optional, `/tick`, `/serverless/reclaim`, `/serverless/warmup` and the lists of users, tenants and access policies need a login.
- 8d10a7c: A migration runs its statements as they were written. A `;` inside a text, as in `VALUES (1, 'a;b')`, no longer splits the statement, `'it''s'` no longer breaks it, and `2.0` no longer becomes `2`, which could store a wrong quotient. Create a migration again if it still waits and contains such a value.
- 7a41af6: Update `h2`, `tokio`, `prost`, `http-body-util` and `aes-gcm`, and `grpc` and `compress` in the Go driver. The new `h2` counts refused HTTP/2 streams and limits reset streams more strictly.
- 3aaeac7: A database with an `HLL`, `SKETCH` or `FILTER` from v1.61 or older starts again. The first writable start moves each one to `red.sketches` with its value and removes its old collection. A read-only server or a replica reads them where they are.

  A start that is refused because of an unknown collection model no longer writes to the files, so the version that wrote them can still open them.

- f45b013: A sort key that the server can't compute is now an error instead of being ignored: a window function or `EXISTS` in `ORDER BY`, and a name from the select list inside an expression, such as `ORDER BY ABS(diff)`. Before, the rows kept their stored order, so a `LIMIT` returned the wrong rows and a `DELETE` with such a subquery removed them.
- fe1bec4: Keep the rows without a match in a `LEFT`, `RIGHT` or `FULL` join when the other table has a row policy. A row that the policy hides now gives the same answer as a row that does not exist.
- 6226ebf: Reading and saving large tables needs less CPU: a page of 16 KB is no longer copied each time the server passes it on, and its fingerprint is calculated once per change instead of twice.
- 9fb70bc: A row policy `TO PUBLIC` counts for everyone, with and without a login.
- a656a4e: `QUEUE EXTEND` on a queue with durable leases no longer drops the leases of every `LEASE_DURABILITY VOLATILE` queue on the server. Before, their consumers could no longer acknowledge the messages they were working on, and other consumers got the same messages again.
- a656a4e: A server that stops while it stores a failed queue delivery no longer changes how often the message is delivered. The end of the delivery and its attempt count are now written together, so `MAX_ATTEMPTS` holds after a crash too.
- d2228fc: `SELECT … FROM QUEUE`, `QUEUE LEN` and `QUEUE MOVE` could wait forever for a write at the same moment, for example a `QUEUE PUSH` on a primary or a change from the primary on a replica. The write waited for the reader too, so the server accepted no other write until its restart. Such a reader no longer keeps the messages locked while it reads their attempts.
- 40ad970: `COUNT` and `SUM` over a range written as `x >= a AND x < b` now read only the saved columns they need, as they already did for `BETWEEN`.
- 625a7b3: `UPDATE`s run faster and stop for a shorter time. Before each save, the server removes the old versions of the changed rows that no open read can still see, so it no longer writes them to disk. The data file grows less.
- 39b0d95: A replica no longer stops following its primary when a queue message is consumed at the moment it is added. A replica that has stopped for this reason goes on when its primary is updated.
- 9fb70bc: A migration runs with the rights of the user who stored it, and `author` names that user. `APPLY MIGRATION *` leaves out a migration that names no such user, which is every one from v1.62.26 or older: read it with `EXPLAIN MIGRATION`, then apply it by its name.
- 9fb70bc: `CREATE INDEX` needs the right to read the column, and `CREATE UNIQUE INDEX` is refused on a column that is masked for the user. Only `CREATE SCHEMA` and `DROP SCHEMA` change the names of schemas; `SET CONFIG schema.<name>` is refused.
- 9fb70bc: Exports, snapshots, retention, maintenance and repairs need the same right over HTTP and gRPC. Without `RED_ADMIN_TOKEN`, checking the chain of a ledger needs the right to read it, and clearing its integrity flag needs an administrator without a tenant.
- d4132dc: On a new server, a user with the role `read` or `write` can read the columns of a table before the first `GRANT` or access policy. Before, `SELECT amount FROM sales` was refused, although the role allows it (B-869).
- 9fb70bc: Without access policies, a user with the role `read` may look into a queue (`QUEUE PEEK`, `QUEUE LEN`, `QUEUE PENDING`, `SELECT … FROM QUEUE`) and nothing else. Commands that add, take, acknowledge, move or remove messages need the role `write`.
- 9fb70bc: Users with the role `read` may use `POST /query`, `/query/explain`, `/query/stream` and the search requests over HTTP. Every user, also one of a tenant, may change their own password.
- 94d9832: `ROUND(value, places)` now rounds to the given number of decimal places. The second argument was ignored before, so `ROUND(2.345, 2)` returned 2 instead of 2.35. Negative places round whole numbers, for example `ROUND(1234, -2)`. `ROUND`, `FLOOR` and `CEIL` now also round `DECIMAL` values, which came back unchanged.
- 8d10a7c: `SELECT note AS x FROM t WHERE _entity_id = 7` returns the column `x`. Before, the select list was ignored and every column came back under its own name.
- 01471ee: `SEARCH TEXT` and hybrid search look inside documents and JSON columns, at any depth (B-344). The filters of `POST /hybrid/search` work for tables and documents, with every operator, and `FROM ANY LIMIT $1` accepts parameters (B-626).
- 9fb70bc: This patch updates queries, access rules, and request handling across protocols.
- 6cf2460: Settings that had no effect now count. `REDDB_HTTP_HANDLER_TIMEOUT_MS` and `REDDB_HTTP_RETRY_AFTER_SECS` are read (B-507). The stored `logging.level`, `logging.format` and `logging.keep_days` count from the next start (B-660). The configuration file sets the values of a new database, and the log names the settings of the file that don't count (B-578). The server warns about variables that earlier documentation named and nothing reads, such as `RED_REPLICATION_MODE` (B-661). Log entries return objects and lists as they were sent (B-641).
- b7e848e: The options of the text search work. `fields` of `POST /text/search` limits the search to these fields, and a name that no searched row has is an error (B-834). `SEARCH TEXT … FUZZY` and `"fuzzy": true` find words with a few wrong letters, after the exact ones (B-833).
- 6a71704: **A query for a time range now finds every row of a hypertable or a time series.** Before, a `SELECT` with a condition on the time column could leave rows out, while `COUNT(*)` with the same condition counted them. No row was lost. It happened to:

  - rows that were stored after the last checkpoint before a crash, when they began a new chunk
  - rows that came over the HTTP row endpoints instead of `INSERT`, when they began a new chunk
  - rows whose time an `UPDATE` moved to a chunk that didn't exist yet
  - rows with a time before 1970 or a time with a fraction

  After the upgrade, the server reads each existing hypertable and time series once in the background and repairs its list of chunks. You don't have to do anything. Until that is done, a query for a time range without rows can take longer than usual.

  A chunk that was removed with `HYPERTABLE_DROP_CHUNKS_BEFORE` or by a `TTL` appears in the list again if its rows are still stored. A `TTL` removes it again within seconds; run `HYPERTABLE_DROP_CHUNKS_BEFORE` again if you used it.

- 8d10a7c: A `TIME` column no longer accepts text that is no time in a condition. `DELETE … WHERE opens <> 'soon'` could remove every row. It is an error now, as it already is for dates and numbers. `'24:00:00'` and milliseconds such as `'10:00:00.5'` still work.
- c2660da: A call of a function that does not exist, or with a wrong number of arguments, is now an error in every statement and in every place an expression can stand, before a row changes. Until now only the `SELECT` list was checked, and elsewhere the call had no value: `DELETE FROM t WHERE NOT (no_such_function(n) = 1)` deleted every row, and an `UPDATE` with such a condition changed every row.

  A condition that can't be evaluated is also an error, in `SELECT`, `UPDATE`, `DELETE` and `JOIN`: a function gets an argument of a type that it doesn't take, or a `CAST` or a calculation inside its arguments fails. Before, this counted as "not true", and `NOT (…)` around it took every row. `NULL` in a condition now only comes from a `NULL` value, or from a function that answers `NULL` when it finds nothing, such as `JSON_EXTRACT`. Such a comparison is unknown, also inside `NOT (…)`, and matches no row.

  A document field has no declared type. When one document holds another type there, such as `name = 5` for `SUBSTR(name, 1)`, the condition is unknown for that document only: it matches neither the condition nor its opposite. This also holds for `CAST` and calculations, which stopped the whole statement before.

  A row policy with such a call, stored by an earlier version, still lets the database open. It admits no row until you replace it, and the server log names it.

- aa9c769: `VECTOR SEARCH` takes parameters: `VECTOR SEARCH docs SIMILAR TO $1 WHERE lang = $2 LIMIT $3`. A program can now send the vector as numbers instead of writing it into the statement, which the server also reads faster. `THRESHOLD`, `IN (...)` and `CONTAINS` take parameters too. Before, only `SEARCH SIMILAR $1 COLLECTION docs` did. A number in the `WHERE` can also have a sign now (`WHERE a = -4`).
- 8e697b3: Keep outstanding deliveries valid when a volatile FANOUT acknowledgment fails to write. Previously, the failure could cancel active deliveries in other groups on the same queue.
- 15d7a00: When another writer commits while a document `UPDATE` waits for its lock, an expression such as `SET n = n + 1` can now use the index to find matching documents. This avoids scanning the collection for each waiting update.
- 51db527: The column list after a `WITH` name now names the columns: `WITH q (x) AS (SELECT id FROM a) SELECT x FROM q` returned `NULL` in every row, and an `INSERT` stored those `NULL`s. A list with more names than the `SELECT` has columns is an error, and so is a list for `SELECT *`.

## 1.62.26

### Patch Changes

- fc0a655: `COUNT(*)`, `GROUP BY` and the other aggregates work over a query in `FROM` and over `WITH`. Before, `SELECT COUNT(*) FROM (SELECT ...) d` failed with `not found: __subq_d`.
- ce3d222: Approximate vector search now finds enough results after vectors were deleted. `VECTOR SEARCH ... MODE APPROXIMATE` could return too few results, or none, most of all with a condition. `MODE EXACT` was right.
- 4f5c574: Fix wrong `GRAPH SHORTEST_PATH` results with `ALGORITHM bidirectional_bfs` and numeric node IDs. When some of the graph was on disk, the query could report that no path exists or return a longer path than the shortest one (B-166).
- fcefeb4: Keep vector search fast while vectors are being written. A search no longer reads the whole collection again after every write: it compares the changed vectors one by one and uses its compressed copy for the others.
- c279af4: Constants in a select list keep their value and type (B-460). `'007'` no longer becomes 7, `''` no longer becomes `NULL`, and `n / 2.0` keeps its fraction, also in `GROUP BY`, `HAVING`, `ORDER BY`, functions, subqueries and `INSERT ... SELECT`. `UPDATE` and `ON CONFLICT DO UPDATE` accept such constants in a subquery again.

  Two changes that an application can notice:

  - A column without `AS` that gets its name from such a constant can have a new name. `(SELECT '007')` gave `LIT:7` and now gives `LIT:007`. Very large and very small decimals, such as `1e20`, change their name too.
  - In a `JOIN`, a constant without `AS` in the select list has its value. It was `NULL`.

- 5b7aac9: Fix `FANOUT` queues with `LEASE_DURABILITY VOLATILE` that could skip messages for good. It happened when messages were pushed at the same moment as the first read after a start. `DURABLE` queues, the default, were not affected.
- 80dd8df: Tables that you update all the time stay small and fast (B-516): old row versions are removed as fast as steady updates create them. Before, in a table with more than 32,768 rows, the cleanup removed at most 2,048 versions per checkpoint, so the file grew and every scan got slower. After a burst of updates, the rest is removed when the server is less busy.
- 80dd8df: The cleanup of old row versions goes on while the machine is busy, in at most four short turns at a time (B-516). It stopped completely, so a server that its own updates kept busy never cleaned up.
- 5b7aac9: Fix `ALTER QUEUE … SET LEASE_DURABILITY VOLATILE` on a queue in use. In `WORK` queues, the messages that a worker had at that moment were never delivered again. They now come back after their deadline, and `QUEUE ACK … BATCH` accepts them until then.
- 5284750: Writers no longer wait up to 10 seconds for a checkpoint because of one row that did not change. The checkpoint copied the whole table when the removal of old row versions met a running `SELECT`, or when an open transaction had updated or deleted a row.
- c59951e: Replicas follow `QUEUE ACK`, `POP`, `PURGE`, `TRUNCATE QUEUE` and the last `NACK` on a `VERSIONED` queue (B-561). Before, the messages stayed on the replica and were delivered again after it became the primary. Build replicas with `VERSIONED` queues again from an empty folder.
- c59951e: Replicas get the messages that `QUEUE MOVE` puts into another queue (B-567). Before, a replica only removed them from the first queue, so they were lost when that replica became the primary. If you used `QUEUE MOVE` on a primary with replicas, build the replicas again from an empty folder.
- c59951e: Replicas know which queue messages are in work, also when they were read inside a transaction or from a `VERSIONED` queue. After a takeover they are delivered again only when their lock time is over (B-573).
- 170db1d: `disk_space.critical_pct` now sets how full the disk must be for the disk space warning. Until now the server accepted the setting and always used 90%.
- 170db1d: `/metrics` and `/cluster/status` now show the free disk space and how much the data file, the write-ahead log, the replication log and the exports use.
- 170db1d: **Changed status code:** an `INSERT` into a database above `RED_MAX_DB_SIZE_BYTES` now answers HTTP `507 Insufficient Storage`, as documented. It answered `429 Too Many Requests`, which tells a client to try again later; that never helped, because the database stays above its limit until it is made smaller or the limit is raised. If your application looks for `429` here, look for `507`. Over HTTP the JavaScript driver reports `HTTP_507` instead of `HTTP_429`, and the Rust client `Engine` instead of `Protocol`. The other limits that answer `429`, such as requests per second, are unchanged.
- e8d4419: Sending an event to a queue with a `MAX_SIZE` takes less work when many messages wait there: the server no longer loads all of them to count them.
- e8d4419: Events keep going to their queue, however many the server has sent. Until now, after 10 GB of events since the last start, all new events went to the dead-letter queue until a restart, even when consumers had read every earlier event. A queue's `MAX_SIZE` still limits it.
- 37e604e: **Changed status code:** an `INSERT` with more rows than `RED_MAX_BATCH_SIZE` allows now answers HTTP `413 Payload Too Large`. It answered `429 Too Many Requests`, which tells a client to try again later; the same request never helped. If your application looks for `429` here, look for `413` and send fewer rows at a time. Over HTTP the JavaScript driver reports `HTTP_413` instead of `HTTP_429`. The other limits that answer `429`, such as requests per second, are unchanged.
- 37e604e: When `logging.*` changes in the config file, the server now says that it needs a restart. Until now it reported the change as applied and kept logging as before. For the slow-query log it now names the environment variables to use, `RED_SLOW_QUERY_THRESHOLD_MS` and `RED_SLOW_QUERY_SAMPLE_PCT`; the config file never changed these values.
- 34a46a2: A message that a committed transaction took out of a queue stays out after a crash (B-584). Before, `QUEUE ACK`, `POP`, `PURGE`, `MOVE`, `TRUNCATE QUEUE` and a last `NACK` inside `BEGIN … COMMIT` could be lost when the server was killed: the messages were delivered again, although the other changes of the same transaction were kept.
- d7e80a2: A replica refuses `CHECKPOINT`, `MERGE`, `RESET`, `REVERT`, `CHERRY PICK` and `RESOLVE CONFLICT`, as it already refused `CREATE BRANCH` and `CREATE TAG`. Run them on the primary. Before, a replica accepted them and changed its own copy: later rows from the primary could stay hidden there, also after the replica became the primary. `CHECKOUT` and `AS OF` still work on a replica. If one of these commands ran on a replica, build that replica again from an empty folder. (B-593)
- 1a5e10c: A checkpoint of a hypertable reads its rows once, no matter how many time chunks are finished. Before, it read the whole table again for each finished chunk, so the first checkpoint of a table with many chunks could take minutes. (B-601)
- c59951e: Replicas get the `DEDUP` keys of queue messages (B-602). Before, a replica that became the primary accepted a second message with the same key.
- 34a46a2: `ROLLBACK` puts queue messages back also when they are only on disk (B-619). After a checkpoint or a restart, `QUEUE POP`, `ACK`, `PURGE`, `MOVE`, `TRUNCATE QUEUE` and a last `NACK` inside a transaction removed a message at once: after `ROLLBACK`, or when the client disconnected before `COMMIT`, it was lost.

  - `ROLLBACK` also puts deliveries back. Before, a message was no longer in work after `ACK` or `NACK` and `ROLLBACK`, so its consumer could not finish it, and a message stayed in work after `QUEUE READ` and `ROLLBACK`. Now consumer, deadline, attempts and retry delay are as before the transaction, also after a disconnect, a conflict at `COMMIT` or `ROLLBACK TO` a savepoint. Until `COMMIT`, the message stays in work for all other connections.
  - `QUEUE MOVE` works for messages that are only on disk. Before, it failed with "is no longer available".
  - `ROLLBACK` after `QUEUE MOVE` leaves no copies in the destination queue, and other connections see the moved messages only after `COMMIT`.
  - A message that an open transaction took isn't given to another consumer. Before, `QUEUE POP`, `READ` and `MOVE` on a second connection could take it too, so it was delivered twice, or lost when both transactions were rolled back.

- 73ee357: `insert` and `bulkInsert` of the client libraries work over HTTP and gRPC (B-639). The server refused the bodies that most of them send, with `must contain an array field named 'items'` or `must contain an object field named 'fields'`. Nothing was stored. The server now accepts these bodies, so clients that are already installed work without an update. `get` and `delete` by ID are not included yet.

  - `POST /collections/{name}/rows` and the gRPC calls `CreateRow` and `BulkCreateRows` accept a row without `fields`: `{"id": 1, "name": "Ada"}`.
  - `POST /collections/{name}/bulk/rows` accepts `rows` as well as `items`. With `rows`, the answer also has `affected`, `ids` and `rids`.

  If a column of your table is named `fields` and holds an object, send the row as `{"fields": {...}}`.

  Over RedWire, `insert` and `bulkInsert` stored long numbers as text: a JavaScript `BigInt` beyond 2^53, and numbers such as `1e20` or `0.1 + 0.2`. They are stored as numbers now. Rows that are already stored stay as they are.

  A `FLOAT` from 2^63 on, such as `1e20`, came back from a `SELECT` as `9223372036854775807` (B-675). The stored value was right. The answer has it now, too.

- 2ced976: A primary with hundreds of small vector collections saves and starts again. Before, from about 160 to 215 vector collections with rows on a primary, creating a collection and saving failed, and the server did not start again. Such a database opens again with this version. Search data for graphs and text counted towards the same limit. `/health` also stays correct with hundreds of tables with long names (B-651).
- 8e9a083: `red delete <collection> <rid>` deletes the item (B-654). Before, it answered `ok (0 rows affected)` and deleted nothing. If you deleted data with it, check whether the data is still there. When no item has this `rid`, the command now ends with an error.

  Over gRPC, `SELECT * ... WHERE rid = N` returns the same JSON as the same `SELECT` without a condition (B-655). Before, the answer for a document was not valid JSON, and columns of some types, such as `BIGINT`, `DATE` and `UUID`, were `null`. The stored data was right.

- 2d11b0d: A table created after a search can be searched at once.
- f0c02c9: Binary answers over RedWire no longer return `NULL` for stored values of many column types, for example `BIGINT`, `DECIMAL`, `DATE`, `UUID`, `BLOB`, `EMAIL`, `JSON` and `VECTOR` (B-658). This affected `query_binary_with` of the Rust client and prepared statements. The stored data was right. The values are now the same as in the JSON answer: whole numbers, `DATE`, `TIME` and durations come back as integers (a `DATE` as the days since 1970-01-01), and the other types as text. Clients need no update. Passwords and secrets stay hidden, as `***`.
- 8b873ba: Fix `VECTOR SEARCH … MODE APPROXIMATE` on a replica: it never found vectors that arrived after its first approximate search. The same search now also finds vectors at their new place after a change over HTTP or gRPC. The default search, `MODE EXACT`, was not affected.
- 5c38cdc: Keep every confirmed row when `durability.mode` changes while the server runs. After a change away from `strict`, a confirmed write could exist only in memory, so a crash lost it, and checkpoints failed until the next restart.
- abed931: `KV INCR` and `KV DECR` count right while another transaction is open. Before, when several connections changed the same key at the same moment, a counter could lose counts without an error, and the key could be stored twice. The same is fixed for `KV PUT` with `EXPIRE`, `TAGS` or `IF NOT EXISTS`, for `KV CAS` and for `KV DELETE`. Counts that were lost before the update do not come back.
- ebfc8e8: `COPY … FROM '<file>'` stores the same as `INSERT`. Before, it wrote the rows past the checks of the table:

  - queries that use an index didn't find the new rows until a restart, and replicas never got them;
  - letters such as `é` were stored as `Ã©`, and values in `TEXT` columns such as `00123` as the number 123;
  - `DATE`, `TIMESTAMP` and `DECIMAL` values were stored as text or `FLOAT`, defaults as `NULL`;
  - `UNIQUE`, `PRIMARY KEY`, `NOT NULL` and `CHECK` weren't checked, and no event was sent;
  - `ROLLBACK` didn't undo it.

  **If you have loaded files with `COPY … FROM '<file>'`, load them again into a new table.** RedDB can't correct the stored rows afterwards.

  Two things change on purpose:

  - **A file in which a row has too many or too few values is refused completely**, before the first row is stored. Before, missing values became `NULL`, and extra values went into new columns such as `c3`.
  - **Without a header, the values go to the columns of the table in their order.** Before, they went into new columns `c0`, `c1` and so on.

  The rows are stored in batches of 2,000. If a batch is refused, for example because of a duplicate, the error says how many rows of the file are stored; between `BEGIN` and `ROLLBACK`, none stay. It is also faster: 143,000 to 155,000 rows per second instead of 8,400 to 8,700 for a table without an index, and 29,700 to 34,200 instead of 8,400 to 8,900 with an index on an ascending `id`. Foreign tables on CSV files show letters such as `é` correctly, too (B-711).

- 39ec52c: Reading a whole table, collection or index range no longer waits for a read-ahead of pages that are already in memory (B-723). For each page, the server asked the system to load the next one, and waited for a helper thread to answer, also when that page was in its own page cache. It now asks only for pages that aren't there, and without the helper thread.
- 87bbeea: A checkpoint can now reuse prepared rows and index entries when unrelated transactions open or close. It still rechecks rows affected by those transactions before saving them.
- 2690b76: The gRPC call `CreateKv` keeps whole numbers, lists and objects (B-738). Before, it stored them as `NULL` and answered "ok"; text, `true`, `false` and numbers such as `1.5` were kept. Values that were stored as `NULL` before can't be restored; write them again. `tags` that aren't a list of strings are now refused, as over HTTP. Before, they were ignored.

  Over HTTP, `PUT /collections/{name}/kvs/{key}` keeps numbers very close to zero, such as `1e-17`. Before, it stored 0.

- 425c9b4: Replicas and cluster members now reuse the locations of current row versions when applying updates. Previously, each update could read the entire table. The first update after a restart can still read the table once. A missing or stale location can also require another scan.

  If an older fault left a row visible twice on a replica, the first update of its table after startup now closes superseded versions and logs how many it found. Previously only an update to the affected row could repair it. Databases that use branches still scan the table for each update.

- 57bdfae: `red health --http` now asks `/health/live` and `red health --grpc` calls the gRPC Health method. Previously the Docker health check could report success even when a server accepted connections and stopped processing requests. A server that does not answer is now reported as unreachable after about two seconds.

  During recovery the server answers liveness probes. The new `red health ready --http` command checks `/health/ready` and fails until the server is ready. Without a protocol option the command still accepts a response from a RedWire or PostgreSQL port. For private TLS endpoints, the check can read the trusted PEM certificate from `REDDB_HTTP_TLS_CERT` or `REDDB_GRPC_TLS_CERT`.

- 4a6aa9e: One slow statement no longer takes a server out of service (B-761). `/health/ready` answered 503 while a statement ran for longer than 30 seconds over HTTP or RedWire, so Kubernetes and load balancers sent no more requests to that server. It answers 200 now and lists the late statements in `overdue_executions`. It answers 503 only while late statements occupy every place for statements.

  Three more states of a working server no longer give 503:

  - In a cluster, `/health/ready` waits only for the copies of the start. A range that is copied later doesn't take the server out of service.
  - `/health/startup` answers 200 as soon as the server itself has started. Kubernetes restarted a server whose first copies took too long.
  - A replica that couldn't store the last changes tries again by itself (`relay_error`). It stays in service meanwhile, like every replica that is behind.

- e388832: A condition that calculates with a `BIGINT` column compares exactly now (B-764). `WHERE big + 1 = 9007199254740994` rounded numbers above 9007199254740992 and could find the wrong rows, also in `DELETE` and `UPDATE`, in `JOIN … ON` and in `HAVING`. The same was true for `UNSIGNED` columns. Smaller numbers were always right.

  If the result of such a calculation doesn't fit into a `BIGINT`, the statement is an error now ("arithmetic overflow"), as in PostgreSQL. Before, it went on with a rounded number.

- 5910825: `CAST` of a constant now converts it in `INSERT`, `UPDATE` and `ON CONFLICT DO UPDATE`. Before, the constant was stored as it was written: `CAST(2.9 AS INTEGER)` was refused by an `INT` column, and a `TEXT` column stored `2.9` instead of `2`. A constant that cannot have the type is an error, for example `CAST('x' AS INTEGER)`. `CAST(... AS TIMESTAMP)` accepts a written date and time. The change applies to future writes. Check and correct previously stored values using the original data.
- fd782c8: The binary RedWire commands for queue pushes, row inserts, deletes, bulk streams and input streams now wait for the replicas that `RED_PRIMARY_COMMIT_POLICY` asks for. Before, they reported success as soon as the primary had stored the write. With `ack_n` or `quorum`, these commands take longer than before, and they answer `commit_uncertain` when the replicas do not confirm in time. The default policy `local` is not affected.
- 9167c09: `CAST(a AS TEXT)` is `NULL` for a row without a value in `a`. Before, it was the text `NULL`, so `COALESCE(CAST(a AS TEXT), 'none')` never gave `none`, and `CAST(a AS TEXT) || 'x'` gave `NULLx`. An `UPDATE` or `INSERT ... SELECT` with such a `CAST` stored that text. Texts that are already stored stay as they are and must be corrected by hand, for example with `UPDATE t SET note = NULL WHERE note = 'NULL'`, if no row holds the word `NULL` on purpose.
- ea15ede: **Helm chart 0.4.4:** `replication.commitAckN` and `replication.commitDeadlineMs` now work. Before, they set variables that the server doesn't read, and `commitPolicy: ack_n` kept the pods from starting.

  - `commitPolicy: ack_n` with `commitAckN: 2` waits for two replicas. `commitPolicy: ack_n=2` still works.
  - `commitDeadlineMs` is how long a write waits for the replicas. **If you already set it, it takes effect with this version,** also with `commitPolicy: quorum`. The default stays 5000.
  - The chart refuses `commitAckN` with any other policy than `ack_n`, so remove it there before you upgrade. It also refuses a `commitPolicy` that the server doesn't support. One of them is `remote_wal`, which our example named: a primary with it refuses every write.

- 7e8ad39: The Helm chart gives a server 30 minutes to start (before: 150 seconds) and 10 minutes for a planned stop (before: 60 seconds). Kubernetes restarted a server whose recovery took longer than 150 seconds before it was ready. It killed a server whose last save took longer than 60 seconds. If you set `probes.startup.failureThreshold` or `terminationGracePeriodSeconds` yourself, your values stay. A server that hangs during its start is restarted after 30 minutes now, not after 150 seconds.
- 48000db: A checkpoint removes the index entries of changed and deleted rows page by page instead of one by one. Each removal searched the index from its root and wrote the page again. Writers wait less for a checkpoint of a table with indexes.
- 95563be: A checkpoint no longer writes out every row in memory as text to find out whether a collection changed. It did so while writes waited. Writes wait less, most of all for documents and for large tables in memory.
- bb5c269: A checkpoint writes only the vectors, graph nodes and edges that changed. Before, it wrote the whole collection again each time, so inserts became slower as a collection grew.
- 229ef5c: **In a cluster, a `JOIN`, `WITH`, `UNION`, view or subquery that would read only a part of a table is now refused.** When a table has fewer copies than the cluster has servers, no server has all of its rows. A `JOIN`, `WITH`, `UNION`, view, derived table or subquery on such a table used only the rows of the server that got the statement, without an error: answers missed rows, and a `DELETE` or `UPDATE` with a subquery could change the wrong ones. These statements are now refused, and the message names the table. Read each table with its own `SELECT`, which reads every server, and combine the rows in your application.

  Statements that were right still work: every statement on tables with a copy on each server, and `IN`, `NOT IN`, `EXISTS` and `NOT EXISTS` that compare the keys by which both tables are distributed (for `NOT IN`, their primary keys). Vector searches aren't checked yet: on a collection with fewer copies than servers they still search only the vectors of the server that is asked. Nothing changes for a single server or for a primary with replicas.

- 07388e7: **Window functions now see every row of a table in a cluster.** Each server computed `ROW_NUMBER`, `RANK`, `LAG` and every other function with `OVER (...)` for its own rows only, and the answers were put together: with three servers a row number could appear three times, without an error. `SELECT DISTINCT` on columns without the key by which the table is distributed failed with "range ownership changed during distributed read", and `DISTINCT ON` could give a row for each server. Now the server that gets the statement answers from its own copy of the whole table. If the table has fewer copies than the cluster has servers, no server has all rows, and the statement is refused with a message that names the table.

  Statements that compare only rows with the same key, such as `OVER (PARTITION BY id)` on a table distributed by `id`, still work with any number of copies.

  A copy can be a moment behind: a row that was written on one server right before can still be missing in such an answer on another server. In 200 tries this happened once, and the row was there 21 ms later. A plain `SELECT` had none of these.

- b9e2980: **In a cluster, writes from every client now go to all servers that own the rows.** Before, plain statements over PostgreSQL (`psql`), `insert`, `bulkInsert` and `delete` over RedWire, and rows sent with `inputStream`, changed only the rows of the server that got them, and the answer was still "ok". Create a table with `CREATE TABLE` before you write to it: the first `insert` over RedWire into a table that does not exist still creates it on one server only.

  Calls without SQL are refused in a cluster, with a message that names `query()` and `POST /query`: the HTTP and gRPC calls that create, change or delete single rows, documents, nodes, edges, vectors and keys, PostgreSQL `COPY ... FROM`, and bulk streams over RedWire.

  **A `SELECT` on one table over PostgreSQL in a cluster now gives every row or an error.** Before, it showed only the rows that the asked server held, without an error. Outside a transaction and in `BEGIN ISOLATION LEVEL READ COMMITTED` it is now complete. **A plain `BEGIN` uses `REPEATABLE READ`:** in it, and in `SERIALIZABLE`, a server can only read rows that it can show in one common state. If it holds a copy of the whole table, as in a cluster of three servers with three copies, statements without parameters work in every transaction; with parameters, use `READ COMMITTED`. If it doesn't, as with two copies, the read is refused, and the message names the two ways that work.

  A write between `BEGIN` and `COMMIT` over PostgreSQL is refused in a cluster, as it already was over HTTP. Nothing changes for a single server or for a primary with replicas.

- 5910825: `INSERT ... SELECT` and `UPDATE` now write dates, times and timestamps to `TEXT` columns in readable form. Previously a date could be stored as a number of days. This change applies to future writes. Check and correct previously stored values using the original data.
- a2a29b1: Fix writes from DECIMAL into columns of other types. For example, copying 1.5 into a FLOAT column could store 15000.0. Existing rows stay unchanged. Check affected rows against the original decimal values and rewrite them where needed.
- fd782c8: More writes now wait for the replicas that `RED_PRIMARY_COMMIT_POLICY` asks for. Before, they reported success as soon as the primary had stored the write:

  - the HTTP calls that write to a collection without SQL, such as `POST /collections/{name}/rows`, and `POST /streams/input`
  - writes in `POST /query/stream`
  - `INSERT`, `UPDATE`, `DELETE`, `COPY ... FROM STDIN` and `COMMIT` over the Postgres protocol; statements with values sent separately waited already
  - the gRPC call `PatchEntity`

  `DROP`, `ALTER` and `TRUNCATE` do not wait.

  With `ack_n` or `quorum`, these writes take longer than before. If the replicas do not confirm in time, the answer is `commit_uncertain` (HTTP 504): the write is stored on this server but not confirmed. The default policy `local` is not affected.

- f123dcb: `DROP TABLE` now removes a hypertable completely. Before, a table created later with the same name was a hypertable again. At its next start, the server also corrects tables that `CREATE TABLE` made this way in an earlier version, unless they were changed with `ALTER TABLE` later. Their rows stay. After `DROP HYPERTABLE`, a new hypertable with the same name no longer starts with the old list of chunks.
- baa5c57: Writes no longer fail with `Collection already exists` when several clients are the first to use something that RedDB creates by itself: the error queue of a full event queue (`MAX_SIZE`), a new KV or CONFIG collection, or the first `HLL`, `SKETCH` or `FILTER`. With an event queue, the row of such a failed `INSERT` was stored, but its event was missing. If your application then repeated the `INSERT`, the row can be there twice. Keys no longer fail with `expected kv, got table` in the same situation.
- d044ac8: With `probes.type=exec`, the Helm chart now runs `red health ready` for readiness. This keeps pods out of traffic until the server can serve requests. The startup and liveness commands stay the same. Older images treat the new command as `red health`.
- 414ceef: `red health --grpc` now asks for a liveness response without collecting database diagnostics. This helps the check meet its two-second deadline just after a slow recovery. Regular gRPC Health and Ready requests keep their existing behavior.
- f123dcb: `red dump` and `red restore` now keep a hypertable as a hypertable, with its time column, chunk interval, `TTL` and `RETENTION`. `SHOW CREATE TABLE` shows them too.
- 0e37b38: A query such as `SELECT id, email FROM orders WHERE email LIKE 'user1038%'` can use an ordered index on a TEXT column to find matching rows. The full pattern is still checked before applying the row limit.
- 756a9f4: A `JOIN` with `ORDER BY` and `LIMIT` is faster and needs far less memory (B-657). The server kept every row of the join and sorted all of them, also for `LIMIT 10`. It now keeps only the rows that can be in the answer, while the join runs. `ORDER BY` without `LIMIT` is faster in a join, too. The order of the rows is the same as before.
- b545b6a: An inner join with `ORDER BY` on one integer column of the left table and a `LIMIT` can skip assembling rows that would fall outside the requested range. Ties still use the full row to preserve their order.
- a7dd410: A `JOIN` is much faster when one side has few rows and the other table has an index on the join column (B-690). `SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id = 42` read all orders. It now reads the one customer first, and then only the orders of that customer, through the index. This also works for `LEFT JOIN` and `RIGHT JOIN` when the side that keeps all its rows is the small one. Both columns need the same kind of type: whole numbers, `TEXT` or `UUID`. The rows are the same as before. A `JOIN` without `ORDER BY` can list its rows in another order than before.
- 5aabcb6: `INSERT` and `UPDATE` accept a list written in the statement for a `JSON` column of a table, such as `INSERT INTO t (id, tags) VALUES (1, ["a", "b"])`. Before, only an object worked, and a list needed `JSON_PARSE('["a", "b"]')`.
- db8e2c6: Aggregates from `CA_REGISTER` and models from `MODEL_REGISTER` are now there after a restart. Before, they were gone, and `CA_QUERY` and `ML_CLASSIFY` returned `NULL` without an error. The results of an aggregate are not stored: run `CA_REFRESH` after a start. Of a model, only the active version is stored.
- abaecfe: `KV(...)`, `NOW()` and similar functions are never answered from the result cache, also when an unusual space character stands before the parenthesis.
- a6c5783: With `RED_LEASE_REQUIRED=true`, a restart keeps confirmed rows that were not published yet. If another server has taken over in the meantime, the server uses the published copy and moves its own files to a folder next to the data. Its old changes no longer overwrite the rows of the new server.

  **Before you upgrade, stop the server normally:** stop your applications first, then the server with `docker stop`, `systemctl stop` or `SIGTERM`, and wait until its process has ended. The protection begins with the first start of this version. If v1.62.24 or v1.62.25 crashed after confirming rows but before publishing them, those rows may still be missing after the upgrade.

- 3078d7e: Large `INSERT` batches now work with parameters, expressions, vectors, `RETURNING` and signed-in users. The parser applies its 8,192-token budget to one `VALUES` row or `IN` item at a time. It also limits the full statement to 1 MiB, 65,536 parsed cells across `VALUES` rows and 32,768 extra tokens across `IN` lists.
- 4288423: `MERGE` works again after an ordinary `INSERT`. Before, one `INSERT` into any table could make every `MERGE` answer "finish active transactions before moving branch history", although no transaction was open. A `MERGE` is still refused while a transaction is open.
- e53561a: A WORK queue now counts a delivery once, even when the consumer sends `QUEUE NACK`. With `MAX_ATTEMPTS 3`, a job can be delivered three times before it is dropped or moved to the dead-letter queue. Previously the second delivery already reported `delivery_count = 3` and a second NACK ended retries. This does not restore dropped jobs or reset attempts already recorded.
- 74aa8c6: With `RED_BACKEND=fs` or `nfs` and an absolute path, online backups are now in the configured folder. Before, the snapshots and their list went to a folder of the same name below the one where the server was started, usually on the server's own disk, although the answer said `"uploaded": true`. The answer now also has `uploaded_to`, the full path of the snapshot.

  **The server doesn't move backups that are already in the old place.** While they are there, it names both folders in its log at each start and in the answers of `POST /admin/backup` and `GET /recovery/restore-points`. To keep them, copy the files into the new folder. Relative paths keep their meaning, and nothing changes if you already set `REDDB_LOCAL_BACKEND_ROOT=/`.

- c8907ef: A prepared statement keeps working after `CREATE TABLE`, `CREATE INDEX` or another change of a definition. Before, the server refused it with `prepared_needs_replan` until the client prepared it again, so a connection pool could fail after every change. Now the server plans it again by itself. Over the PostgreSQL protocol it is still refused, before it runs, when the names or types of the columns that the client knows have changed: `cached plan must not change result type` (`0A000`), as in PostgreSQL.
- 85ee374: **Prepared statements with `WITHIN TENANT` work.** Before, such a statement with `IN (…)` returned no rows and no error when it was prepared, and every other one was refused with `Unknown query mode`. The same happened over HTTP and in the Rust API when values were sent for `$1`. The tenant, user and role of `WITHIN` count for one run of the statement only, never for the next statement of the connection, and each run checks again whether the user may name them.
- 74aa8c6: With a file store (`RED_BACKEND=fs` or `nfs`) and an absolute path, the writer lease is now in the folder of the remote database file, for example `/mnt/shared/clusters/dev/leases/`. Before, each server looked for it below its own start folder, so two servers with `RED_LEASE_REQUIRED=true` could both accept writes. **Before you start the first of these servers with this version, stop all servers that share its store,** because an older version doesn't see the new lease. This is only for servers that use the lease with such a store. The place of the lease doesn't change for S3, for the other remote stores or for a relative path.

  `POST /admin/failover/promote` now also uses `RED_LEASE_PREFIX`; before, it always used `leases/`. With `RED_LEASE_REQUIRED=true`, the promoted server also renews its lease. Before, the lease ended after 60 seconds unless you restarted the server. A replica can now start with `RED_LEASE_REQUIRED=true`: it leaves the lease to its primary and takes it when it is promoted.

- 916fd6e: `PUT CONFIG red.config 'app.color' = 'red'` now returns an error. Before, it answered OK but changed nothing, because the single quotes became part of the name. Use `SET CONFIG app.color = 'red'`. Other config collections work as before.

  **Check your setup scripts:** a script with such a line can now stop there. The line never had an effect. Correct it as shown, or remove it to keep the setting as it is.

- fd782c8: **`QUEUE READ` returns its messages also while a primary cannot write its replication log.** `QUEUE ACK` then succeeds too, unless the commit policy asks for replicas that have not confirmed it. Before, both answered `queue '...' not found` although the server had stored the delivery or the acknowledgement. Such a read counted as a delivery, so a message could reach its last attempt without any consumer seeing it.

  - Replicas now also get the removal of a message that is acknowledged at that moment, and every message of a `QUEUE PUSH ... BATCH`.
  - When a message has used up its attempts and the dead-letter queue does not take it, `QUEUE READ` and `QUEUE CLAIM` now return the other messages that they have taken. Before, they returned only the error, and those messages stayed hidden until their lock ended.
  - An acknowledgement over the binary RedWire frame now also waits for the replicas that the commit policy asks for. With `ack_n` or `quorum`, it therefore takes longer than before.

- 1112e3e: Conditions on a range, and long `IN` lists, now use the index of the column before the first checkpoint too, and for up to a fifth of the rows, at most 200,000. In v1.62.25, these queries could scan the whole table. A query with `LIMIT` and without `ORDER BY` keeps the old limit, 1/32 of the rows.
- 53205be: Queries that sort, group or join no longer read all settings each time to find their row limit, and `ALTER TABLE … ADD COLUMN … DEFAULT` no longer does so for every row, so it finishes much faster on large tables.
- 877ecbe: The text of a `VECTOR SEARCH` is read once instead of twice, so each search takes less CPU time.
- 5f6c777: `INSERT`, `UPDATE` and `DELETE` are faster, most of all inserts of documents and large inserts on servers with a login. The server read the whole statement once only to learn that it writes, and then again to run it.
- 756e5b1: Binary answers over RedWire (`QueryBinary`) contain every row and column again. Before, `WHERE id = 2` could miss a row whose `INSERT` left a column out, after a restart, and rows inserted after `DROP COLUMN` and `ADD COLUMN`. `SELECT *` could leave out a column that was added after the server started.
- ca55b49: The replication log of a primary no longer gets gaps.

  - **After a full disk:** if the log can't be written, the server first adds what is missing and removes a record that was written only in part. Only then does it write anything newer. Before, newer records could follow the gap, and the replicas stopped with `stalled_gap` until you rebuilt them. A primary could also refuse to start with `wal record lsn ... is before segment end ...`.
  - **With several clients:** a finished write is sent to the replicas only once. Before, a write could end with `replication publication is pending` because another client had already sent it.
  - **When a replica disconnects during writes:** records are written in their order. Before, a newer record could overtake earlier ones. A client then got `replication publication is pending ... wal record lsn ... is before segment end ...`, although its row was stored. One client alone could get this error too.

  **This doesn't repair a replica that has already stopped with `stalled_gap`.** Rebuild it from an empty folder.

- f123dcb: After `red restore` of a dump from a database with users, a new database can now create its first administrator. Before, the first start with login required was refused. A database that already has an administrator keeps it.
- 74aa8c6: `RED_BACKUP_INTERVAL_SECS` now works. Before, no code read it, although several of our examples set it: **servers started from those examples made no regular backups.** It needs `RED_BACKUP_RETENTION_COUNT` too, the number of scheduled backups to keep, because each one is a full copy. The log says at the start which schedule is active, or what is missing. A wrong value never stops the start.

  - `backup.retention_count` works. Only backups that the schedule made are removed, and only after the new one could be read back. Backups made by hand or by earlier versions are never removed. If you never changed the setting, all backups are kept.
  - `SET CONFIG backup.enabled`, `backup.interval_secs` and `backup.retention_count` take effect at once, and the answer says so if all copies stay. A value that can't work is refused. Before, an interval from `SET CONFIG` had no effect. If you set one shorter than an hour that way, it begins to count only when you also set `backup.retention_count`, or set the interval again. Until then the log says so.
  - The next backup is due one interval after the newest one in the store. Before, each restart began the wait again, so a server that restarted every night never made a daily backup.
  - The log says why a scheduled backup failed.

- f123dcb: `red restore` now returns exit code 1 when the dump had passwords or secrets, because a dump doesn't contain them. It leaves these fields empty, lists them at the end, and says that the rows are already in the database. Before, it could store `***` as if it were the value.

  `red dump` now also counts secrets inside arrays in its warning.

- 7ad296f: This patch updates server startup, query processing, and request handling across protocols.
- 247444b: `red service install` now restarts a service that is already running, so that new options take effect. It reports success only after the server has been running for 5 seconds. If the service runs and the certificate file is missing or empty, the command changes nothing and says so. `scripts/install-systemd-service.sh` does the same.
- 5091e27: `red service install` can now set up a service with a login: use `--vault`, `--require-auth` and `--certificate-file <path>` together. `red service print-unit` and `scripts/install-systemd-service.sh` have the same options. If the certificate file is missing or empty, the service is installed but not started, and the command prints the next steps.
- a0f6403: `SET CONFIG` now returns an error for `SECRET('...')`, `PASSWORD('...')` and JSON objects. Before, it answered "config set" but stored only a placeholder, such as `***`, so the value was lost. Use `SET SECRET` for secrets, and set the keys of an object one by one.
- f123dcb: `SHOW CREATE TABLE` now gives SQL that creates the same table, including defaults for dates, identity columns, virtual columns, time to live, partitions, versioning and retention. For an administrator of the server, it also shows masks, tenancy and row policies.
- 7781b7a: When a primary stores a write but cannot write its replication log, the client now gets the error `commit_uncertain`: the write is stored on this server, but not confirmed for replicas, and must not simply be repeated. HTTP answers `504` and gRPC `DEADLINE_EXCEEDED`. Before, most clients got `internal error; see the server log`, although the write was stored. The error for a missed replica confirmation has the same new text.
- dc4c441: `SELECT` on a stream with `SET RETENTION` returns the rows that were inserted without a `created_at`. Before, it left them out as soon as the retention was set, while `COUNT(*)` counted them. The rows were never deleted.
- c9625f1: **A subquery that reads the same table under an alias:** in `DELETE FROM emp WHERE (SELECT COUNT(*) FROM emp b WHERE b.boss = emp.id) = 0`, `emp.id` was read from the row of the subquery and not from the row being checked. The statement could then change, delete or return the wrong rows. Now `emp.id` always means the outer row. In the `SELECT` list and in `EXISTS`, such a subquery gives the right result for each row. In other `WHERE` conditions it is refused with an error before any row changes, like every other subquery that uses the outer row. A subquery that doesn't use the outer row works as before.
- f123dcb: `red dump` now includes the definitions of tables, documents and key-value collections: columns, keys, indexes, masks, tenancy and row policies. `red restore` creates them before the first row. A dump from an earlier version is imported as before: missing tables get no column types and no keys. `red restore` now names these tables at the end.

  `red restore` also keeps the values of identity columns and of `timestamps = true`, and new rows continue after the last identity value. Each row keeps its expiry time, and rows that have expired since the dump aren't restored.

  Import a dump with the same version of `red`, or a newer one. When a dump includes table definitions, `red restore` in v1.62.25 and earlier can import rows without their definitions and exit with code 1.

- 74c8ac9: A query that joins three tables and selects one row by its integer primary key can now use that condition during the first inner join. For example, when joining orders to customers and regions, `WHERE c.id = 41` can find that customer's orders through the index on `orders.customer` before joining the regions.
- 9ef61ca: Trees work after a restart again. With the default or the `embedded` storage preset, `TREE VALIDATE` and all other tree commands said after a restart that the root node was missing, and `DROP TREE` left the nodes in the graph. No nodes were lost, and trees made with earlier versions work again without any repair.
- a3cf35b: An `UPDATE` that computes from the old value, such as `SET n = n + 1`, no longer skips a row inside `BEGIN … COMMIT` while another transaction that changed the same row rolls back.
- b95dd4d: `UPDATE` and `DELETE` with `column IN (...)` find their rows through the primary key or a `HASH` index also when the table is on disk. Before, each statement read the whole table once it had about 32,000 rows; `SELECT` was not affected.
- 16dc700: `UPDATE` of many rows is faster: 50,000 rows of a table with four columns take 1.5 s instead of 25 s. The time now grows in step with the number of rows.
- 9167c09: `UPDATE t SET a = a + 1` no longer fails as a whole when one row has `NULL` in `a`. That row gets `NULL`, as `SELECT a + 1` shows it. The same is true for `-`, `*`, `/`, `%` and functions, for a document without the field, and for `ON CONFLICT DO UPDATE`. `NULL || 'x'` is `NULL`. A column with `NOT NULL` still refuses it. `a += 1` is still refused for `NULL`; the message now says what to write instead.
- 5aabcb6: A `VECTOR(n)` column of a table now refuses a vector of another length: `INSERT` and `UPDATE` return an error and change nothing. Before, such a vector was stored without an error. Rows that already have one stay readable, and you can still update their other columns. `red restore` keeps these rows as they were. A column declared as `VECTOR`, without a number, still accepts every length.
- eda0b72: Vector searches with a condition on the metadata are faster.
- 5aabcb6: `INSERT` and `UPDATE` accept a list written in the statement for a `VECTOR` column of a table, such as `INSERT INTO kb (id, embedding) VALUES (1, [0.1, 0.2])`. Before, only a parameter worked. The text `'[0.1, 0.2]'` and `CAST('[0.1, 0.2]' AS VECTOR)` work too. For `VECTOR(n)`, the list needs exactly `n` numbers.
- cf5fd73: Inserting vectors waits for the disk less often. Each vector was written to the log a second time, with its own wait, also between `BEGIN` and `COMMIT`. A transaction now waits once, at its `COMMIT`, and a single vector once instead of twice. The second record isn't needed: after a restart, the search index is built from the stored vectors.

  After a crash in the middle of a transaction, `MODE APPROXIMATE` could miss vectors that were stored later: an old record of the log replaced them in the search index at each start. This is fixed, also for existing databases. No vector was lost, and exact searches found them.

  **Before going back to v1.62.25 or v1.62.24**, call `POST /checkpoint`, then stop the server. Both versions still replay the old vector log records.

- 9a46e42: `UPDATE` of graph nodes and edges, and `PUT`, `ROTATE` and `DELETE CONFIG`, work again inside `BEGIN … COMMIT` when the graph or the `CONFIG` collection is `VERSIONED`. Since v1.62.19 they were refused in every transaction. Without `VERSIONED` they stay refused, because a `ROLLBACK` could not bring the old values back.
- 9ef61ca: **Before you upgrade: the first `ASK` deletes old audit entries.** Entries older than `ask.audit.retention_days` (90 days unless you changed it) should always have gone away, but after a restart the server didn't find them on disk. The first `ASK` after the upgrade deletes them all. To keep them, set a longer time before that, for example `SET CONFIG ask.audit.retention_days = 3650`.

  The `red.*` views show the right numbers after a restart. Before, some of them counted only what was in memory, so after a restart they showed 0 or nothing until the data was read again. No data was missing.

  - **Views:** `red.graphs`, `red.documents`, `red.queues`, `red.queue_pending`, `red.timeseries`, `red.stats` and `red.columns`. `GET /catalog` also shows the settings of your queues again, not the default ones.
  - **`red.columns`** lists the fields of documents from a sample. In a large collection it reads the first 10,000 documents, about 10,000 of the newest, and all documents in memory. A field that only other documents have can be missing.
  - **`ANALYZE`** counts all rows after a restart. Before, it could store 0 rows, and `EXPLAIN` then showed wrong estimates.

## 1.62.25

### Patch Changes

- [`edadd30`](https://github.com/reddb-io/reddb/commit/edadd303fc7e5d74fa1456ff5a6b636a62d48641) Thanks [@filipeforattini](https://github.com/filipeforattini)! - An `UPDATE` of one row that was confirmed while a checkpoint was running could be missing after a crash that came before the next checkpoint. The same could happen to changes that a server of a cluster had received from another one. Both are fixed.

## 1.62.24

### Patch Changes

- [#3949](https://github.com/reddb-io/reddb/pull/3949) [`2495484`](https://github.com/reddb-io/reddb/commit/249548458c885629b87d979f4477bb61b5e99bf9) Thanks [@filipeforattini](https://github.com/filipeforattini)! - After `ALTER TABLE ... ADD COLUMN`, rows inserted with the new column show its value at once. Before, a `SELECT` that named its columns and had a `WHERE` showed `NULL` until the next restart. `INSERT ... SELECT` stored that `NULL`, and an `UPDATE` or `DELETE` that chose rows with a subquery, such as `WHERE id IN (SELECT id FROM t WHERE ... ORDER BY new_column LIMIT 1)`, could change the wrong row.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Users of a tenant can no longer change settings of the whole server or run its maintenance. Changing row policies or tenancy needs an administrator without a tenant, or an access policy that allows it. `EXPLAIN MIGRATION` needs an administrator without a tenant.

- [#3877](https://github.com/reddb-io/reddb/pull/3877) [`63e7e29`](https://github.com/reddb-io/reddb/commit/63e7e2943f06bd29728088059b621ac1e09b1c88) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Compute aggregates, groups and window functions over arithmetic and `CAST` (B-381). On a single collection, `SUM(price * quantity)`, `MIN(-n)` and `COUNT(DISTINCT n % 2)` returned `NULL` or `0`, and `GROUP BY n % 2` returned no rows, all without an error. `ORDER BY` and `HAVING` can now also use a grouped expression, as in `GROUP BY UPPER(name) ORDER BY UPPER(name)`. Before, `ORDER BY` didn't sort by it and `HAVING` failed. Integer arithmetic in a query now also stays exact above 2^53.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - An `UPDATE` or upsert whose subquery uses `AS OF` is now refused. Run that `SELECT` first and use its values.

- [#3867](https://github.com/reddb-io/reddb/pull/3867) [`2fd3bba`](https://github.com/reddb-io/reddb/commit/2fd3bba9dd2fd4c5aaadc6ed48941a7eac76fe44) Thanks [@filipeforattini](https://github.com/filipeforattini)! - ASK no longer fails when the data it looked up fills the prompt. It shortens long look-up results to fit, and keeps a reply when the provider counts more prompt tokens than RedDB estimated.

- [#3868](https://github.com/reddb-io/reddb/pull/3868) [`3c7f0bc`](https://github.com/reddb-io/reddb/commit/3c7f0bcf9c34a6eafedacaa9391a6a5347c739b2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - When the parser rejects the query that `ASK` wrote, the AI model now gets the parser's error and one new try, even on the last planning step.

- [#3790](https://github.com/reddb-io/reddb/pull/3790) [`9701b52`](https://github.com/reddb-io/reddb/commit/9701b526758f8a532e7d70d1d5d0ca3f6be25994) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up repeated document counts for integer lower bounds when a cached bitmap covers every row visible to the reader.

- [#3789](https://github.com/reddb-io/reddb/pull/3789) [`93d0542`](https://github.com/reddb-io/reddb/commit/93d0542af8ca13243e795c7f468dc9c6acaeedf0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce temporary allocations when parsing JSON literals and encoding binary document bodies while preserving the RDOC v3 format.

- [#3796](https://github.com/reddb-io/reddb/pull/3796) [`b71ed35`](https://github.com/reddb-io/reddb/commit/b71ed359c57e355c5667c693f5f99cdac4e980cf) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Roll back rows from failed grouped batch inserts before publishing secondary indexes or change events when the write-ahead log cannot be flushed.

- [#3801](https://github.com/reddb-io/reddb/pull/3801) [`692ef85`](https://github.com/reddb-io/reddb/commit/692ef8570503854314b8b48faa85daa7a547e027) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix snapshot recovery for named rows when the collection has no declared schema or its column count differs from the stored row.

- [#3791](https://github.com/reddb-io/reddb/pull/3791) [`ece06b4`](https://github.com/reddb-io/reddb/commit/ece06b456ac48603d945fddbf71c114c74e91c96) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Skip unnecessary graph MATCH traversals when a comparison on the first node rules out a path before expansion.

- [#3792](https://github.com/reddb-io/reddb/pull/3792) [`470b5d9`](https://github.com/reddb-io/reddb/commit/470b5d93db092585d64f13faf7a73ac5d1a3fe58) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep analytics sources visible in `red.analytics.sources` after a checkpoint and restart, and preserve existing profiles when adding a new source after reopening.

- [#3788](https://github.com/reddb-io/reddb/pull/3788) [`8666890`](https://github.com/reddb-io/reddb/commit/866689031577c80d9542fe1e62054eca53822e70) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep spatial searches consistent with the reader's snapshot when indexed points move or are deleted by another transaction.

- [#3797](https://github.com/reddb-io/reddb/pull/3797) [`9644237`](https://github.com/reddb-io/reddb/commit/9644237386b54d9e3e27cd1bb9a34a6177a76fb6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Avoid copying an entire collection during an incremental checkpoint when only inserts from open or rolled-back transactions lack retained WAL records. Committed rows still require a WAL record.

- [#3784](https://github.com/reddb-io/reddb/pull/3784) [`8e385f9`](https://github.com/reddb-io/reddb/commit/8e385f9736f7a1616657757ba6b96f07a2e1fc46) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reject stale volatile queue delivery handles after restart and preserve dead-letter messages across retries and replication.

- [#3800](https://github.com/reddb-io/reddb/pull/3800) [`391b6e8`](https://github.com/reddb-io/reddb/commit/391b6e82b4fc23e0e26d8b9d882460c55c1ce8c9) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve custom graph node categories in lookups and MATCH filters, including after reopening a database. Unknown category IDs keep their numeric placeholders.

- [#3798](https://github.com/reddb-io/reddb/pull/3798) [`162a193`](https://github.com/reddb-io/reddb/commit/162a1935d27b777eb39a3fd0559eaad100d564f2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow leading SQL comments before CREATE ANALYTICS SOURCE and CREATE RANKING. SQL now recognizes nested block comments and reports unterminated blocks at the opening delimiter.

- [#3813](https://github.com/reddb-io/reddb/pull/3813) [`e3fb0b6`](https://github.com/reddb-io/reddb/commit/e3fb0b6d0169ec7d6340bdd04f2746a913d979bf) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Publish the server container image as a static binary on a base without Debian's libc or OpenSSL packages. Settings, ports, volumes, user and health check stay the same. On AMD64, expect about 11% more server CPU time and up to 4% fewer requests per second than the previous glibc image in our benchmark. Version and `latest` tags for the server and client images now move only after the vulnerability scan passes on every platform.

- [#3814](https://github.com/reddb-io/reddb/pull/3814) [`ab2120a`](https://github.com/reddb-io/reddb/commit/ab2120aeb65dc12c76a5344d57c7fc601420216e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Release candidates now have their server and client images scanned for vulnerabilities, and the server booted, before the version is tagged. Published images are still scanned before their tags move.

- [#3836](https://github.com/reddb-io/reddb/pull/3836) [`cc89967`](https://github.com/reddb-io/reddb/commit/cc899675c8cf96b96a2cca14b014f4d2eef6a53f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix a stack overflow that could stop the server while it published a generation to the remote backend. The threads that run checkpoints, backups and retention sweeps in the background now have an 8 MB stack instead of the 2 MB default.

- [#3837](https://github.com/reddb-io/reddb/pull/3837) [`b50951a`](https://github.com/reddb-io/reddb/commit/b50951ac52576d80ee998507532ed9045235697d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `DROP FORK` now also deletes the fork's `.warmup` file. It used to stay on disk. The file is about 4 KB at most and holds page numbers, not data.

- [#3820](https://github.com/reddb-io/reddb/pull/3820) [`2db431f`](https://github.com/reddb-io/reddb/commit/2db431ffad438b27d35fe8f3a9751d3803fd3e82) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Return the same rows from spatial searches with and without an H3 index: `NEAREST` no longer misses a closer point near a cell corner, and rows at equal distances are ordered by `entity_id`.

- [#3863](https://github.com/reddb-io/reddb/pull/3863) [`c8ae217`](https://github.com/reddb-io/reddb/commit/c8ae217fd215185334dae9cbd2f6de24bb2b5de5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Memory charged directly to the query buffers counts towards the memory limit again.

- [#3861](https://github.com/reddb-io/reddb/pull/3861) [`9f744c4`](https://github.com/reddb-io/reddb/commit/9f744c426307903208372122271e17ee3eafe158) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `SHOW STATS` and `red.stats` count a queue message as delivered from its first delivery on. They kept it as pending until the second one.

- [#3860](https://github.com/reddb-io/reddb/pull/3860) [`4d14b9b`](https://github.com/reddb-io/reddb/commit/4d14b9b38c68e3a5d3b505ddcbec19efefd90d16) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A query that names a system table by its old name, such as `red_queue_meta`, no longer returns an outdated cached result after the table changes.

- [#3838](https://github.com/reddb-io/reddb/pull/3838) [`a3f8e56`](https://github.com/reddb-io/reddb/commit/a3f8e566716648e0f7f02d4e0dfb980a4780327e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Exact vector search uses a fixed amount of memory for its candidates instead of 16 bytes for every vector in the collection.

- [#3830](https://github.com/reddb-io/reddb/pull/3830) [`ff47927`](https://github.com/reddb-io/reddb/commit/ff47927ef92a92ced11d04aeedb059e229f8616f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix a database file that could not be opened after a power loss during a commit. Recovery now keeps every confirmed commit, drops the interrupted one and logs a warning that says where the log ended. Files already refused for this reason open again with this version.

  A file whose log is damaged before a complete commit is still refused. Converting a standalone file for replication now refuses it too and leaves the original untouched. The error shows the `red salvage` command that recovers such a file. Run it with this version, not an older one.

- [#3830](https://github.com/reddb-io/reddb/pull/3830) [`ff47927`](https://github.com/reddb-io/reddb/commit/ff47927ef92a92ced11d04aeedb059e229f8616f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Commits confirmed by the same disk sync in an embedded file are now recovered together: after a power loss, either all of them are there or none is. A file written by this version opens in v1.62.18 or later, but not in an older version.

- [#3830](https://github.com/reddb-io/reddb/pull/3830) [`ff47927`](https://github.com/reddb-io/reddb/commit/ff47927ef92a92ced11d04aeedb059e229f8616f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix `red salvage` failing with "embedded wal region full" when the source file has more than 64 KiB of commits waiting in its log.

- [#3830](https://github.com/reddb-io/reddb/pull/3830) [`ff47927`](https://github.com/reddb-io/reddb/commit/ff47927ef92a92ced11d04aeedb059e229f8616f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix `red salvage` reporting "0 skipped region(s)" when it had to leave commits out because the log of the source file is damaged. The report now lists every skipped region, with the reason.

- [#3825](https://github.com/reddb-io/reddb/pull/3825) [`4448f06`](https://github.com/reddb-io/reddb/commit/4448f0623c62fbebea58b0cb7862ceecca21c0a0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Approximate vector search no longer returns too few rows when many nearer vectors are not visible to the statement.

- [#3825](https://github.com/reddb-io/reddb/pull/3825) [`4448f06`](https://github.com/reddb-io/reddb/commit/4448f0623c62fbebea58b0cb7862ceecca21c0a0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Exact vector search no longer misses a vector written while another search was building the shared vector cache.

- [#3824](https://github.com/reddb-io/reddb/pull/3824) [`4e3a5be`](https://github.com/reddb-io/reddb/commit/4e3a5be299a051da0b8f642ef1d8c30ca8d7c00d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Run subqueries in the WHERE of an UPDATE and of ON CONFLICT DO UPDATE. They were never run before, so `NOT IN (SELECT ...)` changed every row and `IN (SELECT ...)` changed none. SELECT, UPDATE and DELETE now pick the same rows when a subquery returns NULL or nothing, and an unqualified column that only the outer table declares is refused instead of being read as NULL.

- [#3862](https://github.com/reddb-io/reddb/pull/3862) [`726940b`](https://github.com/reddb-io/reddb/commit/726940bf583bbfecf62677be7aceaa101b82aea5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A subquery that reaches a row test before it ran is now an error. It used to count as "no value", so conditions with `NOT` or `<>` accepted every row.

- [#3826](https://github.com/reddb-io/reddb/pull/3826) [`69ddfba`](https://github.com/reddb-io/reddb/commit/69ddfbaca1e3dc96b8a6c11da6b5ccd2f7a9ab8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `ASK` how-to questions now return the suggested statements over HTTP, gRPC and stdio, `ASK ... PLAN` returns its plan over HTTP and gRPC, and a model that calls several tools in one reply no longer makes `ASK` fail. The default of `ask.max_completion_tokens` is now 2048 instead of 1024, so a reply can be longer and cost more.

- [#3873](https://github.com/reddb-io/reddb/pull/3873) [`dd17ebd`](https://github.com/reddb-io/reddb/commit/dd17ebde593cd6853e48c919ad50a443351f21cd) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The index list shows the full-text index of document collections again, including when it is postponed for lack of memory. It can be disabled by name.

- [#3831](https://github.com/reddb-io/reddb/pull/3831) [`3de94d0`](https://github.com/reddb-io/reddb/commit/3de94d0acfcd845c4c8eba142454c8da3e4c4944) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Warn when a user, password, role, API key or access right is changed over HTTP, gRPC or SQL while the vault is off, because those changes are lost when the server stops. With login on, the server also warns at startup.

- [#3859](https://github.com/reddb-io/reddb/pull/3859) [`7c0a1a8`](https://github.com/reddb-io/reddb/commit/7c0a1a844389ca268bbd824094b09c63965a8c37) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accept a database file name without a folder, such as `--path data.rdb`. Creating a database that way failed with "initialize RedDB metadata: io error", and an existing one opened but could not be checkpointed.

- [#3856](https://github.com/reddb-io/reddb/pull/3856) [`0e6e69c`](https://github.com/reddb-io/reddb/commit/0e6e69c49d804f5450c4a4d6a4de74cd11bf3077) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix vector searches that returned no results after a collection was dropped, created again with the same name and filled with the same number of rows. Exact search was affected in every vector collection, and approximate search in collections created by their first `INSERT`. The bug was in versions 1.62.13 to 1.62.23.

- [#3857](https://github.com/reddb-io/reddb/pull/3857) [`136543a`](https://github.com/reddb-io/reddb/commit/136543a833b61a3c41da075294cebe640b7005e6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Store every `INSERT ... DOCUMENT ... ON CONFLICT ... DO UPDATE`. Once a document had been updated, the next one changed nothing, although the server answered with success: the answer only had no `affected_rows`. This was measured on v1.62.6, v1.62.8, v1.62.18, v1.62.20, v1.62.22 and v1.62.23. Where an application got such an answer, the value was not stored and has to be written again. Tables were not affected.

- [#3858](https://github.com/reddb-io/reddb/pull/3858) [`39cb3c9`](https://github.com/reddb-io/reddb/commit/39cb3c95a569fe56c4eb1f7e545e39cab0b9c167) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `TRUNCATE` now removes every row again. From v1.61.0 to v1.62.23 it kept the rows that a checkpoint had already moved to disk, and still reported success. `DELETE FROM <name>` was not affected.

- [#3869](https://github.com/reddb-io/reddb/pull/3869) [`3d7fb7b`](https://github.com/reddb-io/reddb/commit/3d7fb7b20824a4897409172ba8b80081fb3e6c5e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `red dump` now exports every current row of tables, documents and key-value collections. From v1.61.0 to v1.62.23 it could write an empty or incomplete file and still report success, so check dumps made with those versions. Dumps from v1.62.23 and earlier can also contain deleted rows and old versions of updated rows. If the database has rows that this format can't hold, such as graphs, vectors, time series or queues, `red dump` now fails and names them instead of writing empty records. A failed dump no longer replaces an earlier file. `red restore` brings back documents, keys, binary data, dates, amounts, enums and arrays with their type.

- [#3879](https://github.com/reddb-io/reddb/pull/3879) [`9b009c0`](https://github.com/reddb-io/reddb/commit/9b009c08fb961de4ba77f795f701b35d6e139bc7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Migrations no longer run twice. From v1.61.0 to v1.62.23, the migration commands didn't find migrations that a checkpoint had moved to disk: applied ones were reported as missing, and a migration with the same name could be created and applied again. In all earlier versions, a crash shortly after `APPLY MIGRATION` could also make an applied migration pending again. If the server stops while a migration is still running, check what it changed before you apply it again.

- [#3872](https://github.com/reddb-io/reddb/pull/3872) [`621f9d8`](https://github.com/reddb-io/reddb/commit/621f9d8fd4a252fe40acfb091b1cb38379c752a9) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `SEARCH TEXT` finds rows on disk again. From v1.61.0 to v1.62.23 it only searched rows in memory, so after a checkpoint or a restart it could return nothing, without an error.

- [#3878](https://github.com/reddb-io/reddb/pull/3878) [`3864c80`](https://github.com/reddb-io/reddb/commit/3864c80122ccbb9d0b241a618eeaf1fa53083e96) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `ROLLBACK MIGRATION` is now always refused and changes nothing. It could also remove rows that others had written to versioned tables since the previous commit. To undo a migration, write a new one that reverses the change. If you used `ROLLBACK MIGRATION` on a database with versioned tables, compare those tables with a backup.

- [#3882](https://github.com/reddb-io/reddb/pull/3882) [`83a14f6`](https://github.com/reddb-io/reddb/commit/83a14f6c949003e042c1aa5464b3e00857160b00) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix repeated statements that used the values of an earlier one. RedDB reuses the stored form of a statement when only its values differ. For some statements it put a value in the wrong place, without an error, so the second run could read, change or delete the wrong rows. This affected `IN (SELECT ...)` and `NOT IN (SELECT ...)`, `LOWER(x) IS NULL` and other functions or comparisons before `IS NULL`, `DISTINCT ON`, a value in the select list before a subquery in `FROM`, joins with both `WHERE` and `HAVING`, `NOT IN` with a `NULL`, and strings with a backslash. RedDB now reuses a stored form only after checking that it takes other values correctly.

  Fix the same mistake in statements that a client prepares with values in the text instead of `$1`. RedDB now asks for no values when it cannot place them safely, for example with a subquery or a negative number, and returns an error if the client sends some. Statements with `$1` were not affected.

  Fix a `WHERE` on a view that was ignored. It was always ignored when the statement used parameters such as `$1`, and otherwise when the statement was repeated with another value. The view then returned all its rows. Row policies, masks and tenant rules on the tables still applied.

- [#3871](https://github.com/reddb-io/reddb/pull/3871) [`7612326`](https://github.com/reddb-io/reddb/commit/76123260ad575381a699612da7d5d4158ade6421) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix `MATCH ... WHERE` conditions that found no node or every node:

  - `STARTS WITH`, `ENDS WITH` and `CONTAINS` worked only the first time. When the statement ran again, they matched nothing, and with `NOT` in front they matched everything.
  - A function, arithmetic, `ILIKE`, `IS DISTINCT FROM` or a value on the left side (`LOWER(a.name) = 'alice'`, `a.age + 1 > 30`, `10 = a.age`) never matched, and with `NOT` in front it matched everything.
  - A subquery in the condition gave the same wrong answers. It is now refused with an error.

- [#3891](https://github.com/reddb-io/reddb/pull/3891) [`b7f8378`](https://github.com/reddb-io/reddb/commit/b7f837804b9c4e20173165e8727c7e0b13699d8b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A condition on a column added to a graph with `ALTER TABLE ... ADD COLUMN` now reads its value. Before, `SELECT`, `UPDATE` and `DELETE` could read it as `NULL`, so `WHERE town = 'Rio'` found nothing and `UPDATE g NODES SET ... WHERE town IS NULL` changed every node. It happened at once with the first added column, and with all added columns after a restart.

- [#3887](https://github.com/reddb-io/reddb/pull/3887) [`63f7bd5`](https://github.com/reddb-io/reddb/commit/63f7bd5cd79e73ebfdc5910ee5b7364dfc5f31b5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `CREATE METRIC`, `ALTER METRIC` and `CREATE SLO` keep the definitions that already exist. From v1.61.0 to v1.62.23, metrics, SLOs and event schemas disappeared from the lists once a checkpoint had moved them to disk, and the next new definition replaced all earlier ones. If you defined metrics or SLOs on one of these versions, check the lists `red.analytics.metrics` and `red.analytics.slos` after the upgrade, and create the missing ones again.

- [#3888](https://github.com/reddb-io/reddb/pull/3888) [`5a9aad6`](https://github.com/reddb-io/reddb/commit/5a9aad6b3754102bec983bc6ad84667b55a1079a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Counters (`POST /ec/<collection>/<field>/add`, `sub` and `set`) refuse rows they can't change. Until now they answered `ok: true` for every row, but the amount never reached rows created with SQL or over HTTP, documents or keys. If you used counters, compare the fields with the amounts in the collection `red_ec_tx_<collection>_<field>`. To count something, use `UPDATE t SET n = n + 1 WHERE ...`, which is atomic. Requests without `id` or `value` are refused too.

- [#3889](https://github.com/reddb-io/reddb/pull/3889) [`895fcdb`](https://github.com/reddb-io/reddb/commit/895fcdb3aa76e4b372d9338ed71f551a517f1871) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `GET /logs/<name>/query` finds log entries on disk again. From v1.61.0 to v1.62.23 it only returned entries written since the last checkpoint or restart, without an error. `SELECT` on the same collection was right.

- [#3874](https://github.com/reddb-io/reddb/pull/3874) [`7b9e06b`](https://github.com/reddb-io/reddb/commit/7b9e06b8f39f5571ff7b61fe926376b52eb3bc1a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Apply every condition in the `ON` of an inner join. `JOIN u ON a.who = u.id AND
u.id = 2` read the value `2` as a column name and returned no rows, without an
  error. `ON` of an inner join now takes the same conditions as `WHERE`, including
  other operators, parameters, `OR` and parentheses, which were refused before.
  `LEFT`, `RIGHT` and `FULL` joins, and joins with a graph, path or vector search,
  refuse a value in `ON` instead of returning wrong rows.

- [#3880](https://github.com/reddb-io/reddb/pull/3880) [`eca2e8d`](https://github.com/reddb-io/reddb/commit/eca2e8ddfa8f94b6c9b1e4ecf3c13bf3f1e0daf5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `POST /admin/backup` and `POST /backup/trigger` fail when `RED_BACKEND` or `REDDB_BACKUP_S3_*` names a remote store that the server can't use. Until now they answered `ok: true` with `uploaded: false`, although no copy was made. Official builds don't include S3, so this happened with every `RED_BACKEND=s3` server. The server still starts, and its log now says why the store can't be used. Without a configured store the answer stays the same, with a message that no copy left the server.

- [#3884](https://github.com/reddb-io/reddb/pull/3884) [`30baefd`](https://github.com/reddb-io/reddb/commit/30baefddf17b00adf4cdea0078c370610fd9f3e5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix `GROUP BY`, aggregates and `DISTINCT` inside `WITH` and `FROM (SELECT ...)`. They were ignored without an error. `WITH g AS (SELECT note, COUNT(*) AS c FROM t GROUP BY note) SELECT * FROM g` returned one line per row of the table with `c` as `null`, and `INSERT ... SELECT` from such a query stored those rows. The inner query now gives the same rows as on its own.

- [#3876](https://github.com/reddb-io/reddb/pull/3876) [`a692d86`](https://github.com/reddb-io/reddb/commit/a692d86bf9c90548c1717f39dbf378f769b1333d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix a server that could stop while several connections read at the same time. The memory accounting reported a buffer as released twice when another thread had released it. A real double release is now logged and no longer stops the server.

- [#3885](https://github.com/reddb-io/reddb/pull/3885) [`276f9af`](https://github.com/reddb-io/reddb/commit/276f9affef5cf3b01fa0944d817874535610d89f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `UPDATE`, `DELETE` and `ON CONFLICT DO UPDATE` now return an error when their condition compares with `NULL` using `<>` or inside a `NOT`, such as `n <> NULL` or `NOT (n = $1)` with a `NULL` value. Before, such a condition matched every row that has a value in `n`, so a `DELETE` removed them all. Use `IS NULL` or `IS NOT NULL`. `SELECT` has not changed.

- [#3895](https://github.com/reddb-io/reddb/pull/3895) [`55606f1`](https://github.com/reddb-io/reddb/commit/55606f1bb9ee65f0186dd09d28abf7b4b90e083e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A column named `c` plus a number, such as `c1`, is now read by its name. Before, `c1` meant the second value of the row, so `SELECT`, `COUNT(*)`, `GROUP BY`, `UPDATE` and `DELETE` could test another column, and `DELETE FROM t WHERE c1 = 'x'` could remove the wrong rows.

- [#3904](https://github.com/reddb-io/reddb/pull/3904) [`510517b`](https://github.com/reddb-io/reddb/commit/510517bc01735f7cd7ea7e87cbdb32813cc368b4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Conditions on dates, timestamps, decimals and money now compare the values, not their text. Before, `DELETE FROM t WHERE created < '2025-06-01'` deleted every row of a table with a `TIMESTAMP` column, and `amount < 50` was wrong for a `DECIMAL`. This covers `SELECT`, `UPDATE`, `DELETE` and `ON CONFLICT DO UPDATE`, with values in the text and with `$1`, and also `ORDER BY`, `MIN`, `MAX` and long `IN` lists. The built-in `created_at` and `updated_at` compare with dates too. Text without a time zone is UTC, and a date alone is its midnight. A condition with text that the column's type cannot hold, such as `created < 'yesterday'`, is now an error. Amounts in different currencies have no order in a condition.

  `NOT IN` with parameters or a subquery and `LEFT JOIN ... WHERE b.id IS NULL` no longer select every row when the types differ, such as a `UUID` column with its text or a `DECIMAL` with an `INT`. `ENUM` columns compare with the names of their values: before, `DELETE FROM orders WHERE status <> 'paid'` deleted the paid orders too. An unknown name is an error, and so is such a condition on a subquery or in `HAVING`. `COLOR`, `BLOB`, `EMAIL`, country and currency columns read the text like an `INSERT` does. `CAST(name AS TEXT)` in a select list no longer adds quotes.

- [#3900](https://github.com/reddb-io/reddb/pull/3900) [`f459272`](https://github.com/reddb-io/reddb/commit/f459272779d975eaeae911e8c1ffb4dd273b978d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Find every row through a `BTREE` or `UNIQUE` index on one column. From `CREATE INDEX` until the next restart, `IN`, `OR` and range conditions missed rows that were written after it, and older rows that were on disk but not in memory, in `SELECT`, `UPDATE` and `DELETE`. A `SELECT` with a range could also return a row by its old value. Affects v1.60.6 to v1.62.23. The stored data and the index files are right, so nothing has to be rebuilt after the upgrade.

- [#3916](https://github.com/reddb-io/reddb/pull/3916) [`72b0cb4`](https://github.com/reddb-io/reddb/commit/72b0cb430fff10d19e77082422cbff137692c289) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `LIMIT` without `ORDER BY` returns every row it should. Two kinds of queries could return too few rows, or none: `SELECT ... WHERE n >= 0 LIMIT 10` on an indexed column after a `DELETE`, because deleted rows counted towards the limit, and `SELECT ... WHERE a > 1 AND b < 100 AND c = 3 LIMIT 10` with several indexes, because the index lookup stopped before all conditions were checked. A lookup in a two-column index made by `CREATE INDEX CONCURRENTLY` no longer stops at 200,000 rows, which also left rows behind in `UPDATE` and `DELETE`. Over binary RedWire, `WHERE c = 7` with an index now finds rows in `BIGINT`, `FLOAT`, `DATE` and `TIMESTAMP` columns.

- [#3906](https://github.com/reddb-io/reddb/pull/3906) [`16e015e`](https://github.com/reddb-io/reddb/commit/16e015e14fdbc745562a64ca2029f92cab21e5f7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A subquery in a `JOIN` now runs. Before, `WHERE e.id NOT IN (SELECT ...)` accepted every joined row and `IN`, `=` and `<>` accepted none, without an error, so a `DELETE` or `INSERT ... SELECT` that chose its rows with such a `JOIN` could delete or write too many. Subqueries in the select list and in `ORDER BY` of a `JOIN` gave `FALSE` or `NULL`. The subqueries of a view or `WITH` query that is joined run too; before, its `WHERE ... IN (SELECT ...)` accepted no row. A subquery that reads a column of the outer row is now refused at every depth, also in a statement without a `JOIN`; before, it could find nothing, without an error. `UPDATE ... SET` with a subquery inside a `CASE` stored the value for "no match" in every row; `SET` now refuses a subquery. A nested `SELECT` that uses `EXISTS` or `NOT EXISTS` is an error, also in a `JOIN`.

- [#3930](https://github.com/reddb-io/reddb/pull/3930) [`34443bf`](https://github.com/reddb-io/reddb/commit/34443bff329552b44e10b3b3c198b10ef6b64128) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `EXISTS` and `NOT EXISTS` in the `WHERE` of a nested `SELECT` now return an error. This also applies to a view with `EXISTS` that is used in a nested `SELECT` or a `JOIN`. Before, such a `SELECT` found no rows, without an error, and in a `JOIN` a `NOT IN (SELECT ...)` with it accepted every row, so a `DELETE` could remove all of them. Use `IN (SELECT ...)` there.

- [#3934](https://github.com/reddb-io/reddb/pull/3934) [`f35e02e`](https://github.com/reddb-io/reddb/commit/f35e02e3b30cfa805ccc038693bff01c96872619) Thanks [@filipeforattini](https://github.com/filipeforattini)! - An `UPDATE` or `ON CONFLICT DO UPDATE` whose `WHERE` has a subquery now returns an error when that subquery could choose the wrong rows. Before, such a statement changed the wrong rows or none. It is refused when the subquery has:

  - a value in its select list that could change: text that looks like a number, such as `'007'`, empty text, a number like `2.0`, or another subquery. Write `TRIM('007 ')` and `CAST(2 AS FLOAT)`.
  - a window function in `ORDER BY`. Give it a name in `FROM (SELECT ...)` and sort by that name.
  - a view that isn't materialized. Read its tables directly.

- [#3896](https://github.com/reddb-io/reddb/pull/3896) [`1920bd4`](https://github.com/reddb-io/reddb/commit/1920bd4593617286d6d6ea36f8fed5d51b29f971) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix cached answers that missed a later write. For up to 30 seconds, the same statement could return its previous answer after the data had changed. This affected `MATCH`, `GRAPH` commands and graph functions, `JOIN GRAPH`, `SELECT` with a subquery in `WHERE` or `HAVING`, `SEARCH` without a collection, and `HLL`, `SKETCH` and `FILTER` reads. `NOW()`, `CURRENT_TIMESTAMP`, `CURRENT_TIME` and `KV('collection', 'key')` in a `SELECT` could also repeat an old value. So could `UUIDV7 ()` and `GEN_RANDOM_UUID ()` with a space before the parenthesis. Stored data was never affected.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A text or number in the column list of a `JOIN` is now returned. Before, `SELECT 'hello', b.id FROM a JOIN b ON a.id = b.id` returned `NULL` for it, unless it had a name with `AS`. A `DELETE` with such a subquery can now remove rows that it left alone before. Some constants, such as `'007'` and `''`, can still change.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - If a column is denied for a user, some statements that use the same column name in another place are refused for this user, for example when a view or a document collection is joined with that table. The release notes show how to write them instead. A `JOIN` is refused for a user with a denied or masked column if two tables in it have the same name, or if the alias of one is the name of another, as in `FROM stock x JOIN frozen stock`. Give each table its own alias. Users without a denied or masked column see no change.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The first administrator has the same rights however it was created. Adding documents over the API and with SQL at the same time no longer blocks the server.

- [#3894](https://github.com/reddb-io/reddb/pull/3894) [`2c8d5ea`](https://github.com/reddb-io/reddb/commit/2c8d5ea5ed3300d716738b4ac3fe1753c606b5bb) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The first `GRANT UNMASK` on a server no longer takes the rights of their role from all users who have no grant of their own.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - An index on `org` no longer hides rows from a condition on `deep.org`, a field inside an object. Before, such a condition looked in the index on `org`, so `SELECT`, `UPDATE`, `DELETE` and subqueries missed rows, and `NOT IN (SELECT ... WHERE deep.org = ...)` accepted too many.

- [#3828](https://github.com/reddb-io/reddb/pull/3828) [`bca69ad`](https://github.com/reddb-io/reddb/commit/bca69ad46722db74f59db846674341049426afa3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix replicas that stopped after a write larger than 1 MiB. The primary now sends such a record in its own message, and refuses an item that is too large for one gRPC message (about 30 MiB by default) before it saves it. The replica also logs why its stream failed. Update the primary and its replicas: both sides need this fix.

- [#3908](https://github.com/reddb-io/reddb/pull/3908) [`5fc416d`](https://github.com/reddb-io/reddb/commit/5fc416d01703c2ff2f2bde1c679b2f3c66712cde) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `LIKE` gives the same answer everywhere (B-418). Inside `EXISTS` and `NOT EXISTS`, in a `CASE` of an `UPDATE`, and in parentheses with an expression, as in `NOT (LOWER(email) LIKE '%@example.com')`, it was false for every row without an error, so a `DELETE` could remove every row. `ENDS WITH` had the same problem in `EXISTS`, and `~` in a `JOIN` and in a `CASE` of an `UPDATE`. `LIKE` now also works in a `CASE` of a `SELECT`, accepts another column, an expression or `$1` as pattern, also with `NOT LIKE`, matches a value that contains `%`, and `_` matches one character with an accent. `ILIKE` now works on numbers, as `LIKE` does. A `DELETE` or `UPDATE` with `NOT ILIKE` or `NOT` before a boolean column no longer changes the rows where the column is empty, which a `SELECT` with the same condition doesn't list.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `UPDATE` and `DELETE` on documents now find a field inside an object the way `SELECT` does. Before, they saw such a field as empty: `DELETE FROM docs WHERE deep.org NOT IN (...)` removed every document, and `WHERE deep.org = ...` changed none.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - An `UPDATE` or upsert is now refused if its subquery uses a field inside an object without the name of its table, in a `JOIN` or in an `ORDER BY` with `LIMIT` or `OFFSET`. Write `docs.body.deep.n` instead of `deep.n` or `body.deep.n`. In such a `JOIN`, also write table names and aliases in the same upper and lower case as in `FROM`.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - After an upgrade from an old version such as v1.26.7, queries now read all rows that were stored by one `INSERT` with several rows. Before, `COUNT`, `SUM`, `MIN`, `MAX` and `GROUP BY` could give wrong results for them without an error, and `ORDER BY ... LIMIT` could return empty rows. The stored values were right. If such rows don't fit the definition of their table, for example after `DROP COLUMN` in the old version, the server now logs a warning with the name of the table.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The first start now moves the settings for tenancy and row-level security of databases from versions before v1.48.5. The release notes say what to check.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Table rights, column policies, row policies, tenancy and masks now apply in more places. A read that would return a denied column is refused: name the columns you need.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Prepared statements return every row while another client has an open transaction.

- [#3902](https://github.com/reddb-io/reddb/pull/3902) [`af6ca2b`](https://github.com/reddb-io/reddb/commit/af6ca2b4508426cb495097287a91b77e9ce65d80) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix a primary that could stop answering for everyone when several connections used queues at the same time.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A replica keeps running when a change from the primary removes nothing on it. Before, the replica process stopped, for example after `DROP QUEUE` on the primary, and stopped again at each start.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Replicas now follow more changes of the primary, such as `DROP`, `TRUNCATE` and `ALTER TABLE`. After the upgrade, copy every replica again into an empty data directory. The release notes show the order.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A transaction must fit into one HTTP request or gRPC call. `BEGIN` alone is refused there: send `BEGIN ... COMMIT` in one gRPC batch, or use RedWire or PostgreSQL. Connections end when their user is removed or changed, or their login expires.

- [#3920](https://github.com/reddb-io/reddb/pull/3920) [`9b443d0`](https://github.com/reddb-io/reddb/commit/9b443d0b8b6cc285189a4526b0cb5278ed293ace) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Revoking an API key on a server with an encrypted vault no longer makes the whole server stop answering, and the key no longer appears in the log of slow requests.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Check `SECRET()` and `PASSWORD()` values before they are stored. A bulk client that sends plain text for a `PASSWORD` column gets an error. Add the command `red repair-secrets`.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Refuse a view that reads itself with a clear error. A query can have at most 256 joins, 128 `UNION`s, 32 nested levels and 4,096 tables. A view and a collection can no longer share a name.

- [#3978](https://github.com/reddb-io/reddb/pull/3978) [`2ae1a89`](https://github.com/reddb-io/reddb/commit/2ae1a89fb137145d5058bd28be596b111f886f8a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `INSERT ... ON CONFLICT DO UPDATE` now needs the right to update, and `SELECT` for `RETURNING`. An `UPDATE`, `DELETE`, `MERGE` or upsert that filters by a column masked for the user, or copies it, needs `UNMASK` on that column.

## 1.62.23

### Patch Changes

- [#3764](https://github.com/reddb-io/reddb/pull/3764) [`63f5560`](https://github.com/reddb-io/reddb/commit/63f55600e43635ec1a20935616917918c389db77) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Restore WAL group commit for concurrent single-document inserts while preserving repeatable-read isolation and checkpoint recovery.

- [#3768](https://github.com/reddb-io/reddb/pull/3768) [`6a6792f`](https://github.com/reddb-io/reddb/commit/6a6792ffa2ac1d7cd4315fa57f134eb946ab8b43) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Make multi-row SQL inserts into vector collections atomic so a failed or interrupted statement cannot commit a partial batch.

- [#3776](https://github.com/reddb-io/reddb/pull/3776) [`40fe835`](https://github.com/reddb-io/reddb/commit/40fe835f47b27dc031abf62a854b144a595a0aa4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Skip unnecessary virtual table rewrites and catalog command tokenization for ordinary SQL statements.

- [#3769](https://github.com/reddb-io/reddb/pull/3769) [`704056c`](https://github.com/reddb-io/reddb/commit/704056c3a151d81452df55bb772dbe96f3026547) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Commit multi-row document inserts and their replication records together so a rejected statement cannot leave partial data on replicas.

- [#3779](https://github.com/reddb-io/reddb/pull/3779) [`4f3caf7`](https://github.com/reddb-io/reddb/commit/4f3caf73cb309c0b6ba43f1fdca75eabfb80afc7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Apply collection privileges consistently to index, vector artifact and manifest metadata in the gRPC API (B-161).

- [#3781](https://github.com/reddb-io/reddb/pull/3781) [`0db69a5`](https://github.com/reddb-io/reddb/commit/0db69a5306559058cf62f87687c175f157eb788b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Apply graph and collection privileges consistently to graph reads in SQL, HTTP and gRPC (B-163).

- [#3809](https://github.com/reddb-io/reddb/pull/3809) [`e0c72d2`](https://github.com/reddb-io/reddb/commit/e0c72d2d25eb2b7ec4fbbd36b31cf288226c8c71) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Collection, catalog, index, manifest and change listings return only the collections the caller may read. `GET /physical/*` and its gRPC equivalents now require a platform administrator, so monitoring accounts that read them need that role. Health and readiness probes keep their status codes and no longer name collections to other callers (B-164).

- [#3809](https://github.com/reddb-io/reddb/pull/3809) [`e0c72d2`](https://github.com/reddb-io/reddb/commit/e0c72d2d25eb2b7ec4fbbd36b31cf288226c8c71) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Evaluate the `source_ip` policy condition with the client address on every transport and in cluster forwarding, and apply time conditions without the result cache delay (B-172).

- [#3783](https://github.com/reddb-io/reddb/pull/3783) [`8a563ce`](https://github.com/reddb-io/reddb/commit/8a563ceacf9b9c881c60a8f48f555a3c57506f96) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Docker examples that run without auth now publish their ports on `127.0.0.1` only, so other machines on the network cannot reach them. This covers the Compose cluster demo and the Docker quickstart. The Kubernetes example READMEs now match Helm chart 0.4.3, which turns auth on by default.

- [#3809](https://github.com/reddb-io/reddb/pull/3809) [`e0c72d2`](https://github.com/reddb-io/reddb/commit/e0c72d2d25eb2b7ec4fbbd36b31cf288226c8c71) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Check the recipient and the granted privileges when a tenant administrator uses `GRANT` and `REVOKE` (B-178).

- [#3809](https://github.com/reddb-io/reddb/pull/3809) [`e0c72d2`](https://github.com/reddb-io/reddb/commit/e0c72d2d25eb2b7ec4fbbd36b31cf288226c8c71) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `GRANT` accepts a column list only for `UNMASK`. Earlier versions ignored the list for other privileges and granted the whole table, so review such grants (B-180).

- [#3809](https://github.com/reddb-io/reddb/pull/3809) [`e0c72d2`](https://github.com/reddb-io/reddb/commit/e0c72d2d25eb2b7ec4fbbd36b31cf288226c8c71) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reads across collections (`FROM ANY`, and `SELECT` with a `WHERE` but no `FROM`) now follow the access rules of each collection they cover, and their results are not kept in the result cache. While authentication is enabled, a materialized view must name its collections instead of using this source. A `SELECT` without a `FROM` returns one row when used as a derived table (B-186).

- [#3809](https://github.com/reddb-io/reddb/pull/3809) [`e0c72d2`](https://github.com/reddb-io/reddb/commit/e0c72d2d25eb2b7ec4fbbd36b31cf288226c8c71) Thanks [@filipeforattini](https://github.com/filipeforattini)! - While authentication is enabled, creating a materialized view requires the right to read its sources, and every refresh reads with the current rights of the user who created it. Views without a recorded owner keep their stored rows but are not refreshed until they are recreated with `CREATE OR REPLACE MATERIALIZED VIEW` (B-187).

- [#3808](https://github.com/reddb-io/reddb/pull/3808) [`418acb7`](https://github.com/reddb-io/reddb/commit/418acb726e8e144d83fa3a7b49bc363e3ddabda0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix `SEARCH CONTEXT` and multimodal search missing rows that were stored on disk in collections without a context index. Text search now runs one collection at a time and applies its result limit while reading (B-188).

- [#3809](https://github.com/reddb-io/reddb/pull/3809) [`e0c72d2`](https://github.com/reddb-io/reddb/commit/e0c72d2d25eb2b7ec4fbbd36b31cf288226c8c71) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A policy that denies `config:read` on an entry also applies when the CONFIG collection is read as a table (B-189).

- [#3809](https://github.com/reddb-io/reddb/pull/3809) [`e0c72d2`](https://github.com/reddb-io/reddb/commit/e0c72d2d25eb2b7ec4fbbd36b31cf288226c8c71) Thanks [@filipeforattini](https://github.com/filipeforattini)! - System collections (`red`, `red.*`, `__red_schema_*`) are read-only for every request on every interface, and their undocumented stored records can only be read by a platform administrator. The documented `red.*` views, `SHOW CONFIG` / `SET CONFIG`, `VAULT` commands and `red restore` work as before (B-192).

- [#3809](https://github.com/reddb-io/reddb/pull/3809) [`e0c72d2`](https://github.com/reddb-io/reddb/commit/e0c72d2d25eb2b7ec4fbbd36b31cf288226c8c71) Thanks [@filipeforattini](https://github.com/filipeforattini)! - While authentication is enabled, a materialized view created by a user of a tenant can only be used by that tenant and by platform administrators. After an upgrade, users of a tenant cannot use a materialized view without a recorded owner until a platform administrator recreates it with `CREATE OR REPLACE MATERIALIZED VIEW`. Replacing a materialized view with another definition or owner empties it until its next refresh (B-196).

- [#3809](https://github.com/reddb-io/reddb/pull/3809) [`e0c72d2`](https://github.com/reddb-io/reddb/commit/e0c72d2d25eb2b7ec4fbbd36b31cf288226c8c71) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `red.stats` and `SHOW STATS` return `most_common_values` to platform administrators only. Every other statistic is returned as before (B-198).

- [#3809](https://github.com/reddb-io/reddb/pull/3809) [`e0c72d2`](https://github.com/reddb-io/reddb/commit/e0c72d2d25eb2b7ec4fbbd36b31cf288226c8c71) Thanks [@filipeforattini](https://github.com/filipeforattini)! - CSV foreign tables only read files below the `base_path` of their server. `base_path` is now required, `path` must be relative and cannot contain `..`, and only a platform administrator can create or drop a foreign server (B-204).

- [#3752](https://github.com/reddb-io/reddb/pull/3752) [`e7bddc3`](https://github.com/reddb-io/reddb/commit/e7bddc3475a21041ada5278213f5a114e5b77054) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Avoid full table scans for concurrent deletes when a unique integer primary key identifies one live row visible to the statement. Keep the original scan whenever the lookup is uncertain.

- [#3756](https://github.com/reddb-io/reddb/pull/3756) [`bad1761`](https://github.com/reddb-io/reddb/commit/bad176160ef38868ddaa2070cf0d08d228bb3967) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce parsing for point reads with a single `?` parameter. Small paged BTREE `BETWEEN` queries can reuse rows already decoded for index validation, while larger ranges keep the existing ID lookup.

- [#3751](https://github.com/reddb-io/reddb/pull/3751) [`1a169cb`](https://github.com/reddb-io/reddb/commit/1a169cb7e899e30a5233bce70e22f4944b804132) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Enforce collection IAM Select policy on the versioned KV watch HTTP route so denied readers cannot recover historical values (B-130).

- [#3750](https://github.com/reddb-io/reddb/pull/3750) [`b18dc97`](https://github.com/reddb-io/reddb/commit/b18dc972e04b9370222b72a0947924293b86c23d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Set `REDDB_EXPERIMENTAL_UNIVERSAL_SCAN_ONCE=1` before startup to avoid repeating unindexed cross-collection scans during concurrent writes. This experiment is off by default because sustained reads can increase write latency. Indexed reads retain their retry checks.

- [#3760](https://github.com/reddb-io/reddb/pull/3760) [`399eb0e`](https://github.com/reddb-io/reddb/commit/399eb0e645ee1725515fca0625eb04c16eeb1912) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow the opt-in single-pass universal scan to run when unrelated collections have paged indexes. The experiment remains off by default.

- [#3755](https://github.com/reddb-io/reddb/pull/3755) [`35c03f2`](https://github.com/reddb-io/reddb/commit/35c03f28af459a96155504dd4ed6370c549b6430) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The JavaScript SDK now opens standard Windows file URIs such as `file:///C:/data/app.rdb`. They previously failed with a path syntax error. `file://C:/data/app.rdb` still works.

- [#3757](https://github.com/reddb-io/reddb/pull/3757) [`232d1ed`](https://github.com/reddb-io/reddb/commit/232d1ed431447afdd6ba07a36222e4a7881158e7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Helm chart 0.4.3 works on official release images and turns auth on by default.

  - **Action needed:** `auth.enabled` now defaults to `true`. Set `auth.vaultPassphrase.existingSecret`, or set `auth.enabled=false` to keep anonymous access. Clusters do not support auth yet and need `auth.enabled=false`.
  - **Action needed for `primary-replica`:** replicas now replicate. Before, each one ran as a separate standalone database. When you upgrade, delete the old replica volumes, or replicas miss rows the primary wrote earlier.
  - With auth on, each replica needs its own replication API key. The chart README has the steps.
  - Cluster members and routers no longer crash at startup.
  - `replication.commitPolicy=quorum` now sets the synchronous quorum it needs. Before, the primary rejected writes.

- [#3759](https://github.com/reddb-io/reddb/pull/3759) [`f48ff77`](https://github.com/reddb-io/reddb/commit/f48ff77cd550a94aa7b889cc67eebbf21e966865) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The Kubernetes example manifests and the Compose cluster example now start on official release images. The primary-replica example now replicates, with a separate replication user for each replica, and the Compose cluster members now share data. The standalone, serverless, and primary-replica examples need a new `vault-passphrase` key in the `reddb-auth` Secret. The Compose cluster now needs `REDDB_SUPERVISOR_SHARED_SECRET` to be set.

- [#3758](https://github.com/reddb-io/reddb/pull/3758) [`27b784e`](https://github.com/reddb-io/reddb/commit/27b784e32c127390f812d767664adf32ef4aee84) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Update the docs build parser to parse5 8.1.1 to resolve GHSA-wp8c-jm64-5g84 (B-136).

- [#3762](https://github.com/reddb-io/reddb/pull/3762) [`21a9004`](https://github.com/reddb-io/reddb/commit/21a90043e31f13ddab8f31536091eff0a769f7e7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `red server` now honors `REDDB_NODE_ROLE` and `--node-role` when `--role` is not passed. Before, primaries and replicas configured this way, including those from the Helm chart, ran as separate standalone databases and did not replicate. An explicit `--role` still takes precedence.

  **Before upgrading primary-replica deployments:** if replicas were started without `red replica` or `--role replica`, save any data written directly to them, then empty their volumes so that they copy the primary on first start. A replica that keeps its old volume reports `healthy` but is missing the primary's earlier rows. Replicas now need a reachable primary to start, plus replication credentials if the primary requires auth.

- [#3761](https://github.com/reddb-io/reddb/pull/3761) [`99f6a26`](https://github.com/reddb-io/reddb/commit/99f6a26cca6de33a8716edd5beeb38b557e2aa69) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Stop the stateless router cleanly on SIGTERM or Ctrl-C even when its data nodes are shutting down or unreachable.

- [#3763](https://github.com/reddb-io/reddb/pull/3763) [`1507f6f`](https://github.com/reddb-io/reddb/commit/1507f6f7e5a2091ff6ad90d01b8c84d1d98bffd8) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Honor operator-supplied first-admin credentials when authentication is required, and require `REDDB_BOOTSTRAP_TOKEN` for bootstrap calls that do not come from loopback (B-140).

- [#3780](https://github.com/reddb-io/reddb/pull/3780) [`fcf254e`](https://github.com/reddb-io/reddb/commit/fcf254e91e54eda78b719b1bf60681b1a69e60e0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Update Rust, Go and npm dependencies with published security advisories and audit every Rust lockfile. The Go driver now requires Go 1.26, the oldest release the fixed `golang.org/x/net` supports (B-141).

- [#3765](https://github.com/reddb-io/reddb/pull/3765) [`bd0587c`](https://github.com/reddb-io/reddb/commit/bd0587cbb3c7f112f7371b553774876533918e22) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Prevent concurrent writes from leaving stale results in opt-in adaptive time-series windows. Queries fall back to a raw scan when their snapshot cannot cover the cached data. Adaptive regions remain off by default.

- [#3778](https://github.com/reddb-io/reddb/pull/3778) [`d47ec63`](https://github.com/reddb-io/reddb/commit/d47ec6395af26c4210ba8d3e4e82067f41e18609) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up vector search on collections with a quantized cache. Searches no longer sort every candidate, and metadata filters run before a vector is copied. Results, scores, and tie order do not change.

- [#3777](https://github.com/reddb-io/reddb/pull/3777) [`0f6a356`](https://github.com/reddb-io/reddb/commit/0f6a356d1f212739136ad14b28750156b2a3f94c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow the first disk checkpoint to install a base while keeping a bounded set of uncommitted or rolled-back vector and table inserts in memory.

- [#3785](https://github.com/reddb-io/reddb/pull/3785) [`3f51073`](https://github.com/reddb-io/reddb/commit/3f51073c002599055f8a60e1cf7233bb5b719965) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep the checkpoint catalog count in sync with stored rows when a transaction is open or an insert has rolled back.

- [#3771](https://github.com/reddb-io/reddb/pull/3771) [`80b6939`](https://github.com/reddb-io/reddb/commit/80b6939ce6d338cf88fea4e2fba29616e58d7f18) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Apply collection privileges consistently across collection lifecycle, index maintenance, tree, log and clustering endpoints (B-146).

- [#3767](https://github.com/reddb-io/reddb/pull/3767) [`bc82b04`](https://github.com/reddb-io/reddb/commit/bc82b04d44e77b0aa298e35d3ba736faca6b2fb8) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Skip provably out-of-range integer scores in document bitmap scans and compare simple nested JSON strings without building a JSON tree. Ambiguous values retain the existing evaluation path.

- [#3773](https://github.com/reddb-io/reddb/pull/3773) [`af6c720`](https://github.com/reddb-io/reddb/commit/af6c720f34a51448f2b7186812be3f16f4690d27) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse validated document rows in selective BTREE range queries to avoid a second disk read when the query memory budget permits.

- [#3775](https://github.com/reddb-io/reddb/pull/3775) [`90676a6`](https://github.com/reddb-io/reddb/commit/90676a60a144d7df347d0865757299e3ef6bf742) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce CPU use for multi-row document inserts by encoding unscoped bodies once and preparing conflict fields only for statements with ON CONFLICT.

- [#3772](https://github.com/reddb-io/reddb/pull/3772) [`c3f933f`](https://github.com/reddb-io/reddb/commit/c3f933fd451c99fcaae844cd39d5da5ec33cbeac) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reject out-of-range `WIDTH`, `DEPTH`, `CAPACITY` and `DIM` values in `CREATE SKETCH`, `CREATE FILTER` and `CREATE VECTOR` with a clear error (B-148).

- [#3770](https://github.com/reddb-io/reddb/pull/3770) [`d9285ee`](https://github.com/reddb-io/reddb/commit/d9285ee0e91213b33146277502cc2c1986a20894) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Restore block skipping for filtered hypertable queries ordered by descending time when all base timestamps are proven non-null.

- [#3774](https://github.com/reddb-io/reddb/pull/3774) [`b5f950d`](https://github.com/reddb-io/reddb/commit/b5f950d4d091b8011f8cc7cc8ad64bef505ad7a4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Apply collection policies consistently to keyed SQL and probabilistic commands (B-155).

- [#3748](https://github.com/reddb-io/reddb/pull/3748) [`bdcef77`](https://github.com/reddb-io/reddb/commit/bdcef77163c62b324cfd48d3cb12649212035bb5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Avoid premature checkpoint waits when an insert and its metadata change the same row. Keep the existing writer limits and fall back to conservative pacing when the mutation journal is incomplete.

## 1.62.22

### Patch Changes

- [#3741](https://github.com/reddb-io/reddb/pull/3741) [`fe9d8aa`](https://github.com/reddb-io/reddb/commit/fe9d8aa720e7e3f2e644f273e58925f9697728e0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Start background checkpoints earlier during bulk imports and limit checkpoint pacing to writers that touch the busy collection. Add diagnostic counters for checkpoint triggers and skipped waits.

- [#3732](https://github.com/reddb-io/reddb/pull/3732) [`cf5e583`](https://github.com/reddb-io/reddb/commit/cf5e583cd82302887240656f743ffd84c8bc58e4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Ensure `RedDBRuntime::checkpoint()` flushes post-cut `project_sql_tables()` metadata updates and revalidated sealed projections cleanly so `checkpoint()` leaves zero pending WAL records before offline `scrub_paged` (`B-120`).

- [#3744](https://github.com/reddb-io/reddb/pull/3744) [`de9d25c`](https://github.com/reddb-io/reddb/commit/de9d25c5c0877a8392a93ad9dbac887d818ae036) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse verified, unchanged collection and index trees when shutting down a reopened database with bounded memory. Log slow checkpoint phases to help diagnose shutdown delays.

- [#3728](https://github.com/reddb-io/reddb/pull/3728) [`163d758`](https://github.com/reddb-io/reddb/commit/163d758628b6c3409b91c4c9fc6ac9e3ab781402) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allocate a proper commit-boundary MVCC XID (`xmin > 0`) for autocommit `DOCUMENT` inserts (preserving legacy `xmin = 0` entity readability) so concurrent `REPEATABLE READ` snapshots stay isolated, and fail closed pre-execution on distributed cluster `REPEATABLE READ` / `SERIALIZABLE` reads across remote/sharded owners instead of silently downgrading to fresh peer snapshots.

- [#3733](https://github.com/reddb-io/reddb/pull/3733) [`5b4dc65`](https://github.com/reddb-io/reddb/commit/5b4dc65ecd026af3b760333970f40364c1a9a3c6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add first-class per-connection read-only session enforcement across RedWire (`Hello.read_only` + `FEATURE_READ_ONLY`), PGWire (`default_transaction_read_only=on` with SQLSTATE `25006`), HTTP (`X-RedDB-Read-Only: true` returning `403`), and the SQL query executor, plus canonical 16,384-slot BLAKE3 hash-slot helpers and cross-language golden vectors in `reddb-wire`.

- [#3736](https://github.com/reddb-io/reddb/pull/3736) [`5411bd9`](https://github.com/reddb-io/reddb/commit/5411bd99df7ad128bae6fd95df81edfbcd21c859) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add per-mirror readiness metadata (`hot_mirror_states` and `owner_applied_lsn`) to cluster topology, hot-mirror `MirrorOnly`/`MirrorBounded` local and scatter read routing with zero owner hops, and channel-authenticated (`REDDB_SUPERVISOR_SHARED_SECRET`/mTLS) verified client identity propagation for `ForwardQuery` preserving RLS, tenant isolation, and column masking (`B-118b`).

- [#3734](https://github.com/reddb-io/reddb/pull/3734) [`e7cc396`](https://github.com/reddb-io/reddb/commit/e7cc3962018aa8727caa8c5d1e2a0b7a85582c83) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add unified smart routing (`auto`, `direct`, `single-endpoint`) and strict per-connection `read-only` mode (`mode=read-only|read-write`, `routing=auto|direct|single-endpoint`, `maxLagMs`, `allowPrimaryFallback`) across Rust `reddb-client` and the Python PyO3 driver, eliminating silent primary fallback on read-only connections and unifying 16,384-slot BLAKE3 owner / `hot_mirror_replicas` routing and `0x31` `MOVED` handling into `connect(uri)`.

- [#3735](https://github.com/reddb-io/reddb/pull/3735) [`9b5077a`](https://github.com/reddb-io/reddb/commit/9b5077a9708307990b3f04db1826382ee8235535) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add unified smart cluster routing (`auto`, `direct`, `single-endpoint`), strict per-connection `read-only` mode (with `allowPrimaryFallback=false` default, `Hello.read_only` + `FEATURE_READ_ONLY`, and `X-RedDB-Read-Only: true`), 16,384-slot BLAKE3 hash-slot parity, `hot_mirror_replicas` read preference, and non-transactional `0x31` `MovedRedirect` handling across the JS/TS, Bun, and Go drivers.

- [#3743](https://github.com/reddb-io/reddb/pull/3743) [`f74153c`](https://github.com/reddb-io/reddb/commit/f74153cd6f9f8bdbf76ae21c19193ca749225c6d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add a stateless HTTP and RedWire router for sharded clusters with an optional Helm Deployment and autoscaler. Stop the Rust client from replaying queries after a transaction redirect.

- [#3738](https://github.com/reddb-io/reddb/pull/3738) [`44d94a5`](https://github.com/reddb-io/reddb/commit/44d94a5ae050959a43bd832efd9dea999aecd3ec) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reject RedWire queue wait and subscribe requests before dispatch on read-only sessions, preventing queue lease claims and WAL mutations (B-121).

- [#3740](https://github.com/reddb-io/reddb/pull/3740) [`7c4fae5`](https://github.com/reddb-io/reddb/commit/7c4fae59bb63a1b1c1c4f75aef4aa5e7d40530aa) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce network traffic for distributed queries with ORDER BY and LIMIT. Owners and hot mirrors now send only the rows needed for the requested page when the coordinator can verify the sort order.

- [#3739](https://github.com/reddb-io/reddb/pull/3739) [`ed58b7e`](https://github.com/reddb-io/reddb/commit/ed58b7ec5743a6a33a4c57fd8b0d4ade50a2f025) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reject PostgreSQL logical replication slot drops in read-only sessions and transactions before persistent slot metadata can change (B-126).

- [#3745](https://github.com/reddb-io/reddb/pull/3745) [`c2b44c6`](https://github.com/reddb-io/reddb/commit/c2b44c6359938ac164e35a35a52cb4ac68e57838) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix missing rows when queries combine `rid` with other filters after updates, checkpoints, or `VACUUM`. Searches without `FROM` now find dynamic fields in documents, graph nodes, flexible tables, and time series, including rows stored on disk.

- [#3746](https://github.com/reddb-io/reddb/pull/3746) [`7de2e2c`](https://github.com/reddb-io/reddb/commit/7de2e2ca80d3a81a1a5e2ce60fa39c959208722f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Apply caller-specific column masking to direct collection scan and entity reads over HTTP and gRPC (B-128).

- [#3737](https://github.com/reddb-io/reddb/pull/3737) [`2bd6edf`](https://github.com/reddb-io/reddb/commit/2bd6edf181f0ddd972a349286745857774f426ef) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reclaim unpacked npm platform package size headroom under the 95 MiB release budget by enabling fat LTO (`codegen-units = 1`, `opt-level = "z"`) on the `reddb-io-node` embedded cdylib, adding safe `mold` section GC/ICF (`--gc-sections`, `--icf=safe`) on Linux release builds, and stripping non-allocatable `.comment`/`.note*` sections on Linux native binaries and Node addons without altering the `red` server's `opt-level = 3` / PGO / fat LTO release profile (`B-76b`).

## 1.62.21

### Patch Changes

- [#3704](https://github.com/reddb-io/reddb/pull/3704) [`9df5619`](https://github.com/reddb-io/reddb/commit/9df56195756952c38493b14e78ab8389397265b8) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Encode HTTP `/cache/.../mget` and single-key cache miss responses directly into the final JSON response buffer via `presentation::cache::{write_cache_hit, write_cache_miss}`, eliminating per-entry intermediate JSON tree allocations while preserving exact response bytes, key order, duplicates, TTL metadata, and headers.

- [#3707](https://github.com/reddb-io/reddb/pull/3707) [`3daf33f`](https://github.com/reddb-io/reddb/commit/3daf33f7c39ad1b77159b52e806d7380b3c7c357) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Slice `maintenance_fence` holds inside `reclaim_mvcc_tick_with` into bounded `<= 2 ms` / `<= 64`-deletion slices with fair lock handoff (`unlock_fair`), revalidating collection identity, checkpoint allowance, and MVCC snapshot cutoff on every slice resume while preserving full multi-slice idle cleanup throughput.

- [#3711](https://github.com/reddb-io/reddb/pull/3711) [`c9dcbdf`](https://github.com/reddb-io/reddb/commit/c9dcbdfbcd29f089d012b8f660472e7e5511f424) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate remaining global lock and shared-atomic contention on concurrent point-read hot paths across execution admission, query audit eligibility checks, query-buffer headroom admission, and published secondary hash index lookups.

- [#3716](https://github.com/reddb-io/reddb/pull/3716) [`cce4f5c`](https://github.com/reddb-io/reddb/commit/cce4f5c2f196d91dc455d4308c1a18d4484ecf23) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Introduce a reentrant two-level `PublicationFence` for `UnifiedStore` (`B-106`), replacing the single global `vault_publication_lock` mutex on single-collection paged write paths (`insert_auto_enqueued`, `bulk_insert`, `bulk_insert_preframed_enqueued`, `delete`, and fast-path primary-key updates) with a reader-sharded global barrier plus per-collection stripe serialization while preserving global exclusive barriers for checkpoints, DDL, multi-collection transactions, replication, and compaction.

- [#3721](https://github.com/reddb-io/reddb/pull/3721) [`c3d9807`](https://github.com/reddb-io/reddb/commit/c3d980782c60855a25b4aac76d3ab6be53793e93) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate redundant blank-page cloning, checksum, BLAKE3 digest, and per-page ownership reservation overhead on large overflow writes (`B-114b-1`) by introducing batched `PageStore::allocate_initialized_pages` with direct-stream unpublished overflow writeback, reusing the contiguous unpublished-page write buffer in `pager_io`, parallelizing pure-CPU `value_codec::encode` trials during `BTree::bulk_insert_sorted`, batching `ProofState::write_pending` bottom-up across proof tree levels, and exposing pre-written overflow batch primitives (`prewrite_overflow_batch`, `attach_prewritten_page_proofs`, `bulk_insert_preencoded_sorted`).

- [#3729](https://github.com/reddb-io/reddb/pull/3729) [`45043cf`](https://github.com/reddb-io/reddb/commit/45043cf98ce7fdc44565dd23eb7b52ef34234252) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Pre-write sparse-delta overflow chains and sync file data off-lock before acquiring `vault_publication_lock`, shrinking checkpoint publication lock holds while preserving ownership-epoch reclamation and crash recovery (`B-114b-2`).

- [#3700](https://github.com/reddb-io/reddb/pull/3700) [`374d535`](https://github.com/reddb-io/reddb/commit/374d535a7f13a0ceef06ef7f2354be63aba7aa58) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve adaptive time-series window caches across minute rollovers and append-only checkpoints by promoting completed edge minutes in O(minute_points), tracking newly arriving edge rows from the mutation journal, and surviving pure append-only `backing_revision` advances with fail-closed integrity checks.

- [#3701](https://github.com/reddb-io/reddb/pull/3701) [`51536ee`](https://github.com/reddb-io/reddb/commit/51536eef625d9e1aa0a01e8e66f47a7a32ac61e2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Release off-lock volume-delta handoff leases immediately inside `finish_cut()` before post-cut cleanup, skip eager hypertable chunk sealing and full-table sealed-projection revalidation during hot-path volume deltas while preserving exactness, and pace redundant heavy non-tail index volume deltas on dedicated servers with ample memory and WAL headroom.

- [#3715](https://github.com/reddb-io/reddb/pull/3715) [`4070c74`](https://github.com/reddb-io/reddb/commit/4070c745eba74693fed0ce9cfb161c622fc32611) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix `ORDER BY ... DESC NULLS FIRST/LAST` inverting `NULL` placement across runtime sorting, top-K, aggregate, window, join, DML update, and covering B-tree ordered aggregation paths, and resolve standalone `SELECT` output aliases in `ORDER BY`.

- [#3714](https://github.com/reddb-io/reddb/pull/3714) [`afc95e5`](https://github.com/reddb-io/reddb/commit/afc95e5acad4f5d32ccee3b02596e7c9d96cc32a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Harden the official RedDB Helm chart (`charts/reddb`) and add curated copy-paste-ready Kubernetes deployment examples (`examples/kubernetes/{standalone,serverless,primary-replica,cluster}`) with strict client/internal network separation (`sessionAffinity: None` client Services exposing HTTP/RedWire/optional PGWire only, private headless gRPC/replication Services), mandatory `REDDB_SUPERVISOR_SHARED_SECRET` Kubernetes Secret wiring, default-on `NetworkPolicy` isolating internal gRPC strictly to cluster/replication pods, required 1-pod-per-node anti-affinity, `PodDisruptionBudget`, `/health/ready` probes, bounded `REDDB_MEMORY_BUDGET` support, Artifact Hub/OCI metadata, and expanded automated chart/manifest verification (`scripts/verify-helm-chart.sh`).

- [#3719](https://github.com/reddb-io/reddb/pull/3719) [`c8c60b1`](https://github.com/reddb-io/reddb/commit/c8c60b1ad2f905479155c0144129d0b31678df7f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Compose `placement.allowedHostnames`, per-role `allowedHostnames` / `nodeAffinity`, and custom `affinity.nodeAffinity` with the Helm chart's default required `podAntiAffinity` (`charts/reddb` `0.4.1`) instead of replacing pod anti-affinity when targeting dedicated database node pools or hostnames (`B-110b`).

- [#3718](https://github.com/reddb-io/reddb/pull/3718) [`cb446a0`](https://github.com/reddb-io/reddb/commit/cb446a00ea8b56ec61f49ad9e9d07be0a5320510) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Route single-segment resident SQL `GROUP BY` queries directly to the single-pass `FastSingleGroupTable` path instead of 2-stage radix scatter/gather, while preserving parallel radix execution for multi-segment resident tables and paged/backed execution paths, gated by the `REDDB_DISABLE_SINGLE_SEG_DIRECT_GROUP_BY` kill switch.

- [#3717](https://github.com/reddb-io/reddb/pull/3717) [`4e5d198`](https://github.com/reddb-io/reddb/commit/4e5d19873bd87418285540284899403aa10cfb2b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Enforce collection privilege, tenant/RLS visibility, and masked-column isolation before returning multimodal and indexed search results.

- [#3722](https://github.com/reddb-io/reddb/pull/3722) [`759a89c`](https://github.com/reddb-io/reddb/commit/759a89c907694aab4077364e475f9b26d4d16af0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Expose read-only Prometheus `/metrics` telemetry counters for cluster owner-local vs remote-forwarded request routing (`reddb_cluster_local_handled_total`, `reddb_cluster_forwarded_requests_total`), zero-copy borrowed document partial-aggregation legs (`reddb_document_direct_partial_agg_legs_total`), hypertable zone-map block pruning and projection cache hits/rebuilds (`reddb_hypertable_zone_blocks_total`, `reddb_hypertable_zone_blocks_candidate_total`, `reddb_hypertable_projection_hits_total`, `reddb_hypertable_projection_rebuilds_total`), and covering B-Tree subtree summary counters (`reddb_btree_subtree_summary_*`).

- [#3724](https://github.com/reddb-io/reddb/pull/3724) [`ede0f85`](https://github.com/reddb-io/reddb/commit/ede0f85595d962c3731339f8ca05ac6e1e698861) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate double-parsing on strict literal batch `INSERT` queries in `QueryRequestExecutor::bind`, accelerate string-literal scanning with an 8-byte safe SWAR scanner, and reuse a thread-local Zstd level-3 compressor in native value serialization while preserving byte-for-byte frame parity and all security, policy, and fallback gates.

- [#3727](https://github.com/reddb-io/reddb/pull/3727) [`ec56077`](https://github.com/reddb-io/reddb/commit/ec5607714fc9926340656f3ec994a08553dd8430) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve exact typed `TEXT` and `INT` arguments for `TS_ADAPTIVE_WINDOW` across SQL lowering and parameterized plan reuse so numeric-looking text series keys (`'0'`, `'00'`, `'01'`, `'1'`) are never coerced to integers, and handle integer arguments on native `CREATE TIMESERIES` `metric` columns explicitly without falling through into `tags["metric"]` (`B-116`).

- [#3726](https://github.com/reddb-io/reddb/pull/3726) [`502baee`](https://github.com/reddb-io/reddb/commit/502baee60713e49933826bcf189ff63068aa03c3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Bound `.rdb` page decoder allocations to the available input before parsing.

- [#3730](https://github.com/reddb-io/reddb/pull/3730) [`7503f89`](https://github.com/reddb-io/reddb/commit/7503f890ab285370dfb5197be881199c5da46f25) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Require platform administrator scope for instance-wide HTTP administration and global policy APIs.

- [#3709](https://github.com/reddb-io/reddb/pull/3709) [`5a37d7c`](https://github.com/reddb-io/reddb/commit/5a37d7cdda3745d25ee1aa67a443ba425ae14354) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Extend opt-in (default-OFF) covering BTREE subtree range aggregation with grouped `GROUP BY k` (plus optional `WHERE v BETWEEN`, `ORDER BY k`, `LIMIT`/`OFFSET`), prefix-range `WHERE k = ? AND v BETWEEN` acceleration, and lock-free observability counters (`hits`, `grouped_hits`, `prefix_range_hits`, `interior_leaves_skipped`, and `fallbacks_by_reason`).

## 1.62.20

### Patch Changes

- [#3702](https://github.com/reddb-io/reddb/pull/3702) [`9902152`](https://github.com/reddb-io/reddb/commit/99021525a8a690bfa1b8a32f16fbd64638a5e3d6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accept native paged catalog format versions up to `STORE_VERSION_CURRENT` in offline `scrub_paged` and `compact_paged`, fixing false `unsupported native record format` rejections on fresh V14 databases while still rejecting unsupported legacy and future format versions.

- [#3706](https://github.com/reddb-io/reddb/pull/3706) [`aab2f53`](https://github.com/reddb-io/reddb/commit/aab2f537e76840d0f9a29821fea7307806994437) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix scalar `SUM` and `AVG` returning `0` on columnar table scan, TimeSeries columnar range scan, and adaptive moving-window aggregate paths by keeping `SlottedAggState` exact-integer and floating-point sum slots synchronized behind private fields.

- [#3708](https://github.com/reddb-io/reddb/pull/3708) [`57286e9`](https://github.com/reddb-io/reddb/commit/57286e9f2de7acf245c8baf67f61e4de794a1534) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Enforce authenticated SQL privileges before cluster forwarding and reject remote queries that cannot carry tenant, row policy, or masking context.

- [#3710](https://github.com/reddb-io/reddb/pull/3710) [`c92059f`](https://github.com/reddb-io/reddb/commit/c92059f083856c5dac8600d88db2a3735f67ad40) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix paged-store cluster `SELECT COUNT(*)` skipping disk-backed pages after owner restart (`B-104`) by using backing-aware `try_scan_for_each` / `try_scan_for_each_with_metadata` without holding `catalog.read()` across disk I/O (preserving MVCC + per-row TTL/retention visibility) and gating `can_use_direct_storage_scan` on `has_backing()` and declared column masking; preserve hidden `ORDER BY` sort keys across distributed scatter-read legs and strip them after merge-sort (`B-104b`), and keep `NULLS FIRST`/`NULLS LAST` invariant under `DESC` in distributed aggregate sorting.

- [#3712](https://github.com/reddb-io/reddb/pull/3712) [`869673e`](https://github.com/reddb-io/reddb/commit/869673e2b66b826519758bb283b16d3ef77cec04) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Enforce collection authorization on HTTP eventual-consistency routes and block authenticated raw-field access to tenant-scoped, row-policy, and masked collections.

- [#3684](https://github.com/reddb-io/reddb/pull/3684) [`f487912`](https://github.com/reddb-io/reddb/commit/f487912f3601958666ab9510222ba0053b4a3b23) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add an opt-in, pure in-RAM adjunct subtree aggregation summary and bounded repair-on-read delta ring over existing covering paged BTREE indexes (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`), with exact deferred-row checkpoint seeding, fail-closed ring overflow / churn / generation gates, and zero disk footprint.

- [#3694](https://github.com/reddb-io/reddb/pull/3694) [`c6e78ec`](https://github.com/reddb-io/reddb/commit/c6e78ec9bc8a7957e3d679aef5d2505dd541f948) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support native `CREATE TIMESERIES` (`EntityData::TimeSeries`) points and `EntityData::Row` tables using a `timestamp` column in `CA_REFRESH` source scans and earliest-timestamp bootstrap probes (`B-77b`), resolving `value`, `timestamp`/`ts`, and numeric `fields` consistently across both bootstrap and explicit-window refreshes.

- [#3673](https://github.com/reddb-io/reddb/pull/3673) [`3820c91`](https://github.com/reddb-io/reddb/commit/3820c91e0c4ef3778841f9f18f702ff38992dd84) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add a pruning-only temporal bounds split (`necessary_time_bounds` / `pruning_time_filter` with explicit `residual_required` tracking) alongside unchanged strict `sealed_time_filter` proofs in `hypertable_pruning.rs`, and add the lazy 256-row closed-block `(min_ts, max_ts, prefix_max_ts)` Top-K primitive (`ts_block_summary.rs`) with strict `<` tie safety, overlay/tail handling, and automatic shuffle bypass (`B-79a`).

- [#3689](https://github.com/reddb-io/reddb/pull/3689) [`09ab5d2`](https://github.com/reddb-io/reddb/commit/09ab5d2d2176775354ec0edc600ac33e5c09b196) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wire `B-79a` hypertable necessary-time pruning and lazy 256-row physical block fences into backed Hypertable filtered `ORDER BY <time> DESC LIMIT K` scans (`table.rs`) and windowed `GROUP BY` aggregations (`aggregate.rs`) with strict `i64` timestamps, pre-committed `<= 75%` selectivity admission, full MVCC/overlay/tie parity, and zero eager write tax (`B-79b`).

- [#3691](https://github.com/reddb-io/reddb/pull/3691) [`8053e44`](https://github.com/reddb-io/reddb/commit/8053e447f8ea2b04ecfca5763fb4d6ca981aef30) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accelerate distributed `3N` Document `GROUP BY` and partial aggregations (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`) on both resident and paged stores via a zero-copy borrowed `RDOC` direct scan (`B-81c`), resolving logical `"id"` hash-slot ownership and referenced fields in one stack pass with full MVCC, moderation, install-fence, and fail-closed fallback parity.

- [#3695](https://github.com/reddb-io/reddb/pull/3695) [`a38a1be`](https://github.com/reddb-io/reddb/commit/a38a1bec16b7e93294f4fe08d9446848f6e9a98e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve active and persisted `B-84b` execution-admission analytics reserve policy and attached `B-84a` dashboard aggregate dedupe coordinator across `RedDBRuntime::configure_execution_admission` calls during `RedDBServer` initialization/reconfiguration, and classify RedWire `Query`/`QueryWithParams`/`QueryBinary`/`ExecutePrepared` and binary OLTP frames into `oltp` vs `analytics` execution-admission classes so OLTP writes and point reads use the reserved OLTP slots.

- [#3690](https://github.com/reddb-io/reddb/pull/3690) [`22553e4`](https://github.com/reddb-io/reddb/commit/22553e445b618decd81acb410633eec0cae82066) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add opt-in same-cut in-flight aggregate deduplication (`runtime.dashboard_dedupe.mode = 'off' | 'shadow' | 'enabled'`, strictly default `'off'`) with full scope/MVCC/DDL/tenant/principal/RLS/masking/volatility/TTL isolation, anti-livelock pinned-cut completion, RAII cancellation/drop cleanup, and Prometheus metrics (`B-84a`).

- [#3670](https://github.com/reddb-io/reddb/pull/3670) [`33ca270`](https://github.com/reddb-io/reddb/commit/33ca270613fb5c9bb137a37aa42fe42dd964294c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add an opt-in, default-OFF analytics concurrency cap and OLTP slot reserve policy (`AnalyticsReservePolicy`) with phase-local per-class admission telemetry and Prometheus `/metrics` gauges/counters inside `transport/execution_admission.rs` (`B-84b`).

- [#3692](https://github.com/reddb-io/reddb/pull/3692) [`272cdd4`](https://github.com/reddb-io/reddb/commit/272cdd4d887d1be126d08dd36595e0ef321b8396) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add strictly default-OFF shadow-only per-owner Bloom routing mask observation (`runtime.cluster_bloom_shadow.enabled`, zero pruning, full fan-out preserved, zero-false-negative verification and Prometheus metrics helper) (`B-84d`) and a single last-typed `i64`/`u64` integer shard-key owner memo per scan (`B-74e-1`) in `LiveClusterCoordinator`.

- [#3687](https://github.com/reddb-io/reddb/pull/3687) [`4d895db`](https://github.com/reddb-io/reddb/commit/4d895db51a59c1bbe4fa3f5f6a0d15f4e3493509) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fail closed before the first write when `INSERT INTO <vector> VECTOR (...)` supplies unpersisted column names so `RETURNING *` never fabricates dropped columns, and restore logical-ID fallback for `WHERE id = ...` on borrowed document scans strictly when the document JSON body does not define an explicit `id` field.

- [#3693](https://github.com/reddb-io/reddb/pull/3693) [`2496caf`](https://github.com/reddb-io/reddb/commit/2496caff1ab45976ce54b4a9fdba5a36ff7b657a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve exact 64-bit integer precision (`> 2^53`) and floating-point result types across standalone `DOCUMENT` and `TABLE` `SUM` / `AVG` aggregation paths (including borrowed document scans, parallel/radix numeric group-by, pushdown accumulators, covering BTREE ordered aggregation, and spill codec round-trips), and wire opt-in default-OFF (`REDDB_BTREE_SUBTREE_SUMMARY=1`) covering BTREE subtree range aggregation into SQL query execution with strict fail-closed safety gates.

- [#3699](https://github.com/reddb-io/reddb/pull/3699) [`175bbc9`](https://github.com/reddb-io/reddb/commit/175bbc97fafcc8144199c020f92c6b8a80e81a30) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Index document logical `id` consistently across HASH and BTREE indexes (resident, paged, checkpoint, reopen, and live DML) when a document JSON body omits `"id"`, while keeping explicit `"id"` values (including `"id": null`) authoritative.

- [#3697](https://github.com/reddb-io/reddb/pull/3697) [`c13c710`](https://github.com/reddb-io/reddb/commit/c13c7104be86afae4b9372ac010f9d305e29a449) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Prevent already-expired TTL rows from resurrecting inside open `BEGIN`/`REPEATABLE READ` snapshots after `sweep_individual_ttl_tick` unschedules the swept row (`B-95`) by tracking retained historical metadata expiries lock-free in `SegmentManager::has_any_metadata_expiry_versions()` (including across cold reopen) and gating all read, fast-path, KV list, and cluster direct-scan shortcuts on it without re-sweeping swept rows.

- [#3703](https://github.com/reddb-io/reddb/pull/3703) [`f7378ed`](https://github.com/reddb-io/reddb/commit/f7378edcd3fe094ed88f238c01c83c91cc3a9fb8) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Persist cluster owner `RangeCursor` positions durably on the owner's WAL (coalesced onto the owning collection's WAL lane and `async_window` override with zero extra fsyncs), recover persisted owner cursors on restart/catalog replay, and fail closed while advancing the owner LSN floor if a mirror ever reports a higher persisted frontier than the owner (`B-96`).

- [#3698](https://github.com/reddb-io/reddb/pull/3698) [`0ce3590`](https://github.com/reddb-io/reddb/commit/0ce3590fdc15e0fc4866a2bd8976d4637459b643) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Require a shared supervisor secret when authenticated data or witness nodes start, while preserving explicit no-auth development deployments.

- [#3705](https://github.com/reddb-io/reddb/pull/3705) [`aa54890`](https://github.com/reddb-io/reddb/commit/aa548901cc366992787322f36e9b9ec433395b13) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Enforce authenticated caller privileges and tenant policy on clustered RedWire binary bulk inserts.

## 1.62.19

### Patch Changes

- [#3657](https://github.com/reddb-io/reddb/pull/3657) [`64b81ff`](https://github.com/reddb-io/reddb/commit/64b81ff7ed313f9da4cf0dc8540aabfb26d25a7f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse bounded per-worker Zstd L1 compression contexts, zero-copy single-fragment framing, and non-blocking identical-ordered-batch frame sharing across hot-mirror replication shippers while preserving per-peer ordering, sequence numbers, backpressure, fencing, and byte-identical `RDCB` wire output.

- [#3662](https://github.com/reddb-io/reddb/pull/3662) [`8ec3bba`](https://github.com/reddb-io/reddb/commit/8ec3bba87ee1d6a6c40d145c58e85ffc066dd23c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - fix(cluster): align unaliased distributed aggregate column names with standalone SQL output (`count(*)`, `count(col)`, `count()`, `sum(col)`, `avg(col)`, `min(col)`, `max(col)`) while preserving explicit `AS` aliases.

- [#3660](https://github.com/reddb-io/reddb/pull/3660) [`5e2734d`](https://github.com/reddb-io/reddb/commit/5e2734dfe915ab97de15420308ccf125790b8e14) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add pre-serialization Top-K partial aggregate pruning for distributed `GROUP BY ... ORDER BY ... LIMIT/OFFSET` queries when the sharding key guarantees one-owner-per-group (`B-70`) or when `ORDER BY` forms a strict total order over the full `GROUP BY` key (`B-70b`), preserving exact split-group merge semantics and zero wire-format changes.

- [#3659](https://github.com/reddb-io/reddb/pull/3659) [`8493743`](https://github.com/reddb-io/reddb/commit/849374383144ff09dc90e7d275768cd688640a9b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accelerate ordered `GROUP BY ... ORDER BY group_key [ASC|DESC] [LIMIT/OFFSET]` numeric aggregations using existing covering paged BTREE indexes with consume-before-advance cursor merging, Pigeonhole completeness certification, MVCC/policy/SSI safety gates, and prefix-row + overlay cost gating.

- [#3658](https://github.com/reddb-io/reddb/pull/3658) [`2ccfd94`](https://github.com/reddb-io/reddb/commit/2ccfd943e1df3900ca2e7a4e14d2947f26eb5f92) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce embedded single-file WAL overflow checkpoint storms during sustained multi-row transaction bursts (`B-72b`) via bounded dynamic WAL region reservation (`2–8 MiB`, clamped under tight memory budgets), coalesce multi-chunk page ownership retirements/detaches in `StoreOwnershipRecorder` behind one durability barrier, and skip redundant WAL sync/truncate calls on already-clean lanes in `truncate_through`.

- [#3665](https://github.com/reddb-io/reddb/pull/3665) [`3111092`](https://github.com/reddb-io/reddb/commit/3111092ec66cc86109bd06f95b8a90da5111efd6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accelerate clean embedded `.rdb` reopen by eliminating redundant per-row snapshot allocations, schema realignment passes, per-row segment locking, and cloning index rebuild scans:

  - **Direct columnar snapshot decoding (`entity_codec.rs`, `metadata_codec.rs`, `snapshot.rs`)**: pre-peeks V10+ auxiliary collection contracts to resolve declared table schemas before decoding rows, reuses one `Arc<str>` table name per collection, and decodes interned/named user table rows directly into aligned columnar `RowData` while retaining named-map representation for `red.*`/`red_*` system collections and dynamic/duplicate-key edge cases.
  - **Bulk private snapshot adoption (`segment.rs`, `manager.rs`, `resident_snapshot.rs`)**: adopts each collection chunk under one exclusive segment lock directly into `flat_entities` + `flat_headers` for ascending/multi-run IDs, eliminates per-cell `column.to_string()` zone-map allocations, preserves TTL expiry projections and duplicate-ID rejection, and skips O(N) `compact_recovered_rows()` when snapshot rows already match the declared schema `Arc`.
  - **Zero-allocation index restoration & O(1) resident XID resume (`index_store.rs`, `impl_runtime_index_registry.rs`, `impl_lifecycle.rs`)**: estimates index restoration growth and backfills resident `HASH`, `BTREE`, `BITMAP`, and 2-column composite `BTREE` indexes directly from borrowed columnar slots under single pre-reserved index locks (preserving workspace budget enforcement and single-source document fallback), tracks monotonic `max_observed_xid` on segments for O(1) resident XID floor resume, and avoids cloning `red.config` rows on boot.

- [#3681](https://github.com/reddb-io/reddb/pull/3681) [`76b57b5`](https://github.com/reddb-io/reddb/commit/76b57b57a9b508a6b4785068dafac056c478ecd3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add typed `LOCAL_INSTALL_PENDING` fencing with verifiable snapshot-install progress waits and post-read cut revalidation for pure local cluster reads (such as `KV LIST` on returning nodes), enforce strict per-leg `(collection, owner, range_id, slot_start, slot_end, epoch)` validation before and after execution on both scatter coordinators and `handle_forward_query` receivers, and filter watch-only `kv` CDC notifications during cluster `CONFIG` range replication so `DELETE CONFIG` tombstones persist across all hot mirrors.

- [#3664](https://github.com/reddb-io/reddb/pull/3664) [`b0b4b72`](https://github.com/reddb-io/reddb/commit/b0b4b72fe97f56b79e24f7ca7b8f1c46c99be3ce) Thanks [@filipeforattini](https://github.com/filipeforattini)! - chore(release): optimize `drivers/node` release profile (`opt-level = "s"`, thin LTO, `strip --strip-unneeded`) and enforce a 95 MiB unpacked package size budget in `npm-platform-packages` and `release.yml` so `@reddb-io/red-*` packages publish reliably without registry delays.

- [#3663](https://github.com/reddb-io/reddb/pull/3663) [`5618381`](https://github.com/reddb-io/reddb/commit/5618381154c706eb39d196c283e072de5cc8bdc0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix concurrent `ContinuousAggregateEngine::refresh` double-counting (`SUM` doubling), drop/re-register stale state resurrection, full-history clones on refresh/query, and 1970-to-current cold-start wasted refreshes; add explicit late-data bucket replacement (`refresh_window` / 3-arg `CA_REFRESH`) and MVCC/reopen/cancellation-safe SQL `CA_*` execution.

- [#3672](https://github.com/reddb-io/reddb/pull/3672) [`74df35d`](https://github.com/reddb-io/reddb/commit/74df35dec7ea53cb5bddcf29838c6d9b6aaccf56) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add opt-in TimeSeries adaptive moving-window regions (`B-78a`) and vectorized storage `HyperLogLog` merge + exact IEEE-754 bit-trick finalizer (`B-78b`):

  - Default-off (`off` / `reference`), runtime-configurable (`shadow` / `opt_in` / `candidate`) 60-entry 1-minute moving-window rings with 3-of-8 recency-2 admission, bounded slot/byte LRU budgets, zero-write-overhead delta suffix-append & targeted destructive revision invalidation via `SegmentManager::checkpoint_mutations_since`, strict fail-closed fallbacks (TTL, active transactions, SSI, branches, policies/masking, non-integer/NULL inputs), and exact parity across `CREATE TIMESERIES`, `CREATE HYPERTABLE`, and mutable `CREATE TABLE`.
  - Separate opt-in dense storage `HyperLogLog` window acceleration (`hll_enabled = true`, `hll_min_rows = 8192` sparse gate, never replacing exact `COUNT(DISTINCT)` or subtracting sketches), branchless byte-wise max zip merge, exact bit-trick `2^(-r)` finalizer across all 256 register values and precisions `p4..=p18`, SQL readback/control helpers (`TS_ADAPTIVE_STATS`, `TS_ADAPTIVE_RESET`, `TS_ADAPTIVE_WINDOW`, `TS_HLL_MERGE_EVAL`), and live `/metrics` export.

- [#3668](https://github.com/reddb-io/reddb/pull/3668) [`0682f0e`](https://github.com/reddb-io/reddb/commit/0682f0eb7c9df52c4a1f3a169f38c795818ce35f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Extend compiled prepared point-lookup `SELECT` fast paths (`FastPointLookupPlan` and `ReddbStmt`) to `DOCUMENT` collections as well as `TABLE` collections, projecting `RDOC` fields directly into typed binary columns on `ReddbStmt` without AST cloning, `StatementExecutionFrame`, `UnifiedRecord` boxing, or JSON round-trips while preserving MVCC transaction visibility, DDL/index invalidation, RLS, and dynamic PII masking guards.

- [#3669](https://github.com/reddb-io/reddb/pull/3669) [`f8f9589`](https://github.com/reddb-io/reddb/commit/f8f9589f5eff2c8cfbd440bebd8d846dee99b2a4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add a typed embedded KV binary C ABI (`reddb_kv_open`, `reddb_kv_get`, `reddb_kv_value_*`, `reddb_kv_put_*`, `reddb_kv_delete`, `reddb_kv_close`) and authoritative runtime entry points (`resolve_typed_kv_collection`, `execute_typed_kv_get`, `execute_typed_kv_put`, `execute_typed_kv_delete`) that bypass SQL formatting, AST parsing, and JSON-RPC framing while enforcing `VAULT` and non-KV model exclusion, exact-ms TTL expiration, and full MVCC transaction/savepoint/rollback ACID parity.

- [#3671](https://github.com/reddb-io/reddb/pull/3671) [`7078657`](https://github.com/reddb-io/reddb/commit/7078657da29d83be1740ffacdeb4bcafe73b3cef) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve HASH and BTREE index plans on clustered scatter-gather reads by evaluating range ownership privately against matched visible entities instead of injecting an alias projection for the shard column (`body` / `__reddb_shard_key`), preventing full-table scans and avoiding materializing or exposing private shard columns.

- [`da43f21`](https://github.com/reddb-io/reddb/commit/da43f216df176d7bab588cfc311fb7ccc294f755) Thanks [@filipeforattini](https://github.com/filipeforattini)! - fix(cluster): route secondary-key `UPDATE`/`DELETE` through owner-range-scoped replicated scatter-writes (`B-82`), enforce error-checked `CREATE INDEX`/`DROP INDEX` cluster DDL propagation (`B-81a`), and make cluster statement classification exhaustive so mutating DML/DDL never silently falls back to `LocalOnly`.

- [#3666](https://github.com/reddb-io/reddb/pull/3666) [`3172289`](https://github.com/reddb-io/reddb/commit/3172289324b1a559dcc4d9c8629643883dd76b85) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix explicit transaction (`BEGIN ... ROLLBACK` / `SAVEPOINT`) ACID atomicity and isolation for non-versioned KV collections (`KV PUT`, `KV DEL`, `KV INCR`/`DECR`, `KV CAS`, `KV INVALIDATE TAGS`, and batch `INSERT INTO <kv> KV VALUES (...)`): defer transactional store WAL actions, tombstone prior committed versions under the active XID instead of physically deleting them before `COMMIT`, restore prior versions/TTL/tags on rollback, and enforce MVCC visibility on `KV GET` and `KV LIST`.

- [#3675](https://github.com/reddb-io/reddb/pull/3675) [`30cc588`](https://github.com/reddb-io/reddb/commit/30cc588b2fca946383feb8abb93b27868ac77c19) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fail closed before local or mirror mutation on unsupported explicit multi-statement cluster write transactions (`BEGIN`/`COMMIT`/`ROLLBACK`) with abort-only session fencing until `ROLLBACK`, and replicate durable `FANOUT` consumer-group ACK/ACK BATCH/SEEK progress (watermark and out-of-order confirmed message IDs in `red.queue.meta`) atomically across cluster mirrors with monotonic epoch/sequence fencing and quorum enforcement.

- [#3678](https://github.com/reddb-io/reddb/pull/3678) [`6825837`](https://github.com/reddb-io/reddb/commit/682583752a782184485e21860540919521f5f309) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix primary-replica replication of durable `red.queue.meta` consumer-group metadata (`QUEUE GROUP CREATE`, `QUEUE GROUP SEEK`, durable `QUEUE READ` leases, and `FANOUT` `QUEUE ACK` watermarks and out-of-order ACK holes), invalidate follower `queue_hot_index` state on `red.queue.meta` inserts and deletes, and fail closed when `FANOUT` `QUEUE ACK`, `QUEUE ACK BATCH`, or `QUEUE GROUP SEEK` is invoked inside an explicit `BEGIN` transaction.

- [#3682](https://github.com/reddb-io/reddb/pull/3682) [`a6184a3`](https://github.com/reddb-io/reddb/commit/a6184a3bdd623a270a543a62589eca85bf826d10) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fail closed `QUEUE GROUP CREATE` and all `FANOUT` `QUEUE READ` operations (both `DURABLE` and `VOLATILE`, existing and implicit `_fanout_*` consumer groups) inside explicit `BEGIN`/`COMMIT`/`ROLLBACK` transactions (`B-86d`) before resolving/creating consumer groups or delivering leases, while leaving `PEEK`/`LEN`/`PENDING`, `WORK` queues, and all autocommit paths unchanged.

- [#3676](https://github.com/reddb-io/reddb/pull/3676) [`4785a2a`](https://github.com/reddb-io/reddb/commit/4785a2a3e16fba9988e5a34413e76f1d9e6fcfba) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix `DOCUMENT` `UPDATE ... WHERE id = <numeric|numeric-text>` target resolution (`B-87`) so user JSON `"id"` fields are never misrouted through the physical `EntityId` shortcut, preserving exact index/scan matching across single, duplicate, and `rid`-colliding documents while keeping explicit `rid` / `entity_id` / `_entity_id` system-identity lookups intact.

- [#3677](https://github.com/reddb-io/reddb/pull/3677) [`9f3a6a7`](https://github.com/reddb-io/reddb/commit/9f3a6a796747082d3d503c854b3365e5387855fa) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix native `CREATE TIMESERIES` persistence, filter resolution, and paged secondary index projection: initialize new writable paged and embedded databases on the current native codec (`>= V12`) before accepting WAL records so `TimeSeriesData.fields` survive checkpoints and crash-recovery, fail closed before write/WAL side effects on legacy `< V12` files, resolve `TimeSeriesData.fields` ahead of physical `id` fallback across compiled and generic SQL filters, support `WHERE rid = <N>` lookups on native time-series collections, and project `EntityData::TimeSeries` fields in paged hash and B-tree secondary indexes across checkpoints and reopens.

- [#3686](https://github.com/reddb-io/reddb/pull/3686) [`54228ca`](https://github.com/reddb-io/reddb/commit/54228ca27be7bdc873c607e25d578d7c9fdd1cff) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Initialize brand-new empty embedded single-file and in-memory databases at `STORE_VERSION_CURRENT` and persist the empty snapshot under the embedded writer lock before accepting writes so extra timeseries fields succeed immediately before the first checkpoint and survive abrupt reopen without blindly promoting existing snapshotless WAL containers.

- [#3680](https://github.com/reddb-io/reddb/pull/3680) [`9bf251c`](https://github.com/reddb-io/reddb/commit/9bf251c2d3476ce9ede13e79bdfc9d96189e3397) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix primary-replica KV replication so transactional non-versioned KV overwrites (`PUT`, `INCR`, `DECR`, `CAS`, and batch `INSERT KV` inside `BEGIN ... COMMIT`) emit predecessor `Delete` records before replacement `Insert` records in statement order, and autocommit `KV DELETE` / `KV INVALIDATE TAGS` commit physical deletes and their `RBO1` replication outbox atomically in one WAL batch before acknowledging.

- [#3679](https://github.com/reddb-io/reddb/pull/3679) [`127c799`](https://github.com/reddb-io/reddb/commit/127c7993203e3f8d0e03ffed1da828c7ca01ff0f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Replicate `DROP INDEX` through the primary logical replication outbox and compare full index definitions on replicated `CREATE INDEX` so followers drop and recreate same-name indexes accurately live and across reopen (`B-93`), and fail closed non-MVCC specialized mutators (`HLL`/`SKETCH`/`FILTER`, `CONFIG`, `GRAPH` node/edge `UPDATE`, non-versioned `VECTOR` `DELETE`, and `DROP INDEX`) inside explicit `BEGIN ... ROLLBACK` transactions (`B-92`).

- [#3683](https://github.com/reddb-io/reddb/pull/3683) [`df9ab83`](https://github.com/reddb-io/reddb/commit/df9ab8325e59444fa093ac79b106f171d2623d4e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fail closed `CREATE INDEX` (including `UNIQUE`, `HASH`, `BTREE`, `BITMAP`, and `CONCURRENTLY`) inside explicit `BEGIN`/`SAVEPOINT` transactions (`B-93b`) before building/registering any index or advancing replication head LSN, matching `DROP INDEX` and leaving autocommit `CREATE INDEX` unchanged.

## 1.62.18

### Patch Changes

- [#3647](https://github.com/reddb-io/reddb/pull/3647) [`ab843b7`](https://github.com/reddb-io/reddb/commit/ab843b7645890973210c6a194d546b6da2df3430) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Enforce bounded disk residency across explicit transactions (`BEGIN`/`COMMIT`), purge unused `mimalloc` pages under memory pressure (`mi_collect(true)`), and harden tight-budget bulk loads against container OOM (`B-46b`):

  - Run statement/post-commit residency checkpoint checks at explicit `BEGIN` and `COMMIT` boundaries (sampling live `SegmentArena` bytes after write transactions, refreshing accounting, and trimming unused allocator pages off-lock).
  - Register a process-global allocator trim hook (`register_allocator_trim_hook`) wired to `mimalloc`'s `mi_collect(true)` in `red` so static `musl` + `mimalloc` builds return freed arena pages immediately instead of waiting on `mimalloc`'s 1000 ms default purge delay.
  - Guard off-lock volume publication handoffs under tight memory headroom (`SegmentArena >= threshold / 3`), serialize concurrent writers with bounded waiting at lock-free memory-pressure boundaries, and trim freed background staging arenas on tight/pressured budgets.
  - Bypass `PlanCache` for keyed `KV`/`VAULT` commands and large mutations (`> 2 KiB`) on the parameterized AST path, and cap `SlowQueryStore` SQL retention to `2048` bytes while preserving full secret/credential redaction.

- [#3640](https://github.com/reddb-io/reddb/pull/3640) [`75171d5`](https://github.com/reddb-io/reddb/commit/75171d5ec4ae162cce09a20b15da1bb9996cda5c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Batch multi-row `INSERT INTO ... KV VALUES` commits and enable live `async_window` durability on embedded single-file stores (`B-59` + `B-58`):

  - Batch multi-row `InsertEntityType::Kv` statements in `impl_dml.rs` through a new `kv_write::create_batch` helper that writes all rows via one `MutationEngine::apply` / `bulk_insert` WAL commit, and capture `bulk_insert` + per-row `set_metadata` writes in a single WAL commit when `WITH TTL` / metadata clauses are present (`B-59`).
  - Wire live `SET CONFIG durability.mode = 'async_window(<ms>)'` / `'sync'` / `'strict'` and per-collection `async_window` overrides onto embedded single-file stores via bounded async WAL buffering in `EmbeddedCommitSession` + `commit.rs`, with WAL-overflow snapshot fencing in `impl_core_a.rs`, immediate flush on tighten/close, and `#[cfg(not(target_family = "wasm"))]` lazy timer flushing (`B-58`).

- [#3643](https://github.com/reddb-io/reddb/pull/3643) [`eb603f9`](https://github.com/reddb-io/reddb/commit/eb603f9268853ecad07b8926b587081705f786c2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Enforce fail-closed causal read-your-writes and bookmark routing in `reddb-client` (`B-60`):

  - Reject `ReadConsistency::Causal` with `ErrorCode::ConsistencyUnsupported` on non-gRPC transports (`red://`, `reds://`, `http://`, `https://`, `ws://`, `wss://`) and direct non-gRPC `query_json` calls instead of polling unverified replica LSN metadata and silently executing unbookmarked SQL.
  - Preserve server-verified `QueryCausal` enforcement across replica-to-primary fallbacks, handle stale topology when a replica begins re-bootstrapping, add explicit `CausalFallback` policy (`Primary` vs `FailClosed` on deadline expiry/unavailability), and avoid redundant retries on a lagging or unreachable primary while never auto-retrying ambiguous writes.
  - Wire `query_with_params_and_options` through `Transport`, `GrpcClient`, `RemoteRouter::query_routed`, and `Reddb` so parameterized causal queries forward both parameters and bookmark tokens with full parity against `query_json`.

- [#3645](https://github.com/reddb-io/reddb/pull/3645) [`f3ee7e4`](https://github.com/reddb-io/reddb/commit/f3ee7e4c37f9abcf4305cc9e347db86bf1d9bb9f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Replace inverse-seconds cursor stepping in `HealthAwareRouter` with normalized smooth weighted round-robin strictly over the already-filtered eligible replica subset (eliminating 1,000–4,000-request burst runs, `256/0` cold-start skew, and first-eligible remapping skew on filtered topologies), add per-router initial phase offsets so independent clients stagger cleanly at startup, and wire client routing/causal/topology regression tests into CI (`B-61`).

- [#3646](https://github.com/reddb-io/reddb/pull/3646) [`a37beef`](https://github.com/reddb-io/reddb/commit/a37beeff63ad169425a7e999822491418b44caf4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate per-recipient `Bytes::from_owner` allocations on active primary-to-replica WAL streams (`B-62`):

  - On the active-stream publish path (`active_wal_streams > 0`), transfer each owned encoded `Vec<u8>` into `bytes::Bytes` once with bounded retained capacity (`owned_vec_to_bounded_bytes`), sharing cheap `Bytes` handles across `WalBuffer`, `ProjectionMsg::Append`, and every streaming `GrpcWalStreamRecord` while keeping the 0-stream `Arc<[u8]>` path unchanged.
  - Add verified O(1) tail-position lookup on monotone `WalBuffer` rings with `partition_point` fallback, cap `PrimaryProjectionWorker::coalesced` retained capacity, pre-reserve `take_wal_stream_chunk` record vectors, and compute exact `GrpcWalStreamRecord` wire lengths before popping records so oversize chunks fail closed without extra clones.

- [#3648](https://github.com/reddb-io/reddb/pull/3648) [`a4889a9`](https://github.com/reddb-io/reddb/commit/a4889a946225c3e4d7db93422d386ee470a732cb) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Pilot direct local execution for eligible single-key cluster reads on range owners (`B-66`), bypassing single-flight wave serialization and per-read `SingleFlightKey` heap allocations on `RouteDecision::Local` while preserving 100% of owner/epoch/generation/MVCC/RLS fencing and next-wave single-flight coalescing on `RouteDecision::Forward`, plus cache-line-striped atomic shadow telemetry (`ReadCoalescerTelemetry`) and `REDDB_CLUSTER_LOCAL_READ_COALESCING` rollback toggle.

- [#3653](https://github.com/reddb-io/reddb/pull/3653) [`b091356`](https://github.com/reddb-io/reddb/commit/b091356bda84f583cd504b36ffc557a808ce4b70) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Enforce exact-millisecond TTL deadlines, read-side expiry filtering across KV and SQL surfaces, and cluster-replicated owner TTL/retention reclamation (`B-67`):

  - Anchor a single authoritative millisecond `_expires_at` deadline at write and renewal time across KV (`EXPIRE` / `INCR` / `CAS`) and SQL (`WITH TTL` / collection default TTL), preventing `metadata_expiry_deadline_ms` from clamping `_expires_at` down to whole-second `created_at * 1000 + _ttl_ms` while preserving legacy `_ttl_ms`/`_ttl`-only rows and explicit renewal semantics.
  - Preserve entity metadata on backed keyed reads (`try_project_key_entity_with_metadata` / `try_scan_for_each_with_metadata`) and enforce exact `now_ms >= deadline_ms` visibility on `KV GET`, `KV LIST`, `KV LIST PREFIX ... LIMIT`, `KV LIST ... AS JSON` (filtering after per-key winner selection with bounded lexicographic refill), and SQL `SELECT` without relying on the background sweeper.
  - Filter cluster range ownership before batch truncation in `sweep_individual_ttl_tick_at` (eliminating hot-mirror deadline starvation) and route owner TTL and retention deletes through `LiveClusterCoordinator::intercept_query` so hot mirrors physically reclaim expired rows via replicated deletes and converge across restarts.

- [#3649](https://github.com/reddb-io/reddb/pull/3649) [`fa6e11a`](https://github.com/reddb-io/reddb/commit/fa6e11a77e53138b0318185bf834d57cae93edc1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow strict exact-grammar read-only `KV GET` and `KV LIST` statements to route to eligible read replicas when callers opt into explicit replica read consistency (`Eventual`, `BoundedStaleness`, or `Causal`), while failing closed to the primary on all writes, `WATCH`, `VAULT`, `CONFIG`, `red.*` namespaces, comments, placeholders, multi-statement inputs, and any non-matching or trailing tokens (`B-68`).

- [#3650](https://github.com/reddb-io/reddb/pull/3650) [`45a2fc2`](https://github.com/reddb-io/reddb/commit/45a2fc20c57cd4fe8a36ec32c737ac63a995ae84) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix distributed SQL aggregation correctness across sharded clusters (`B-69`): narrow the `COUNT(*)` scatter shortcut strictly to literal `COUNT(*)` while preserving explicit output aliases and multi-owner `OFFSET`/`LIMIT`, route `COUNT(col)`/`COUNT(NULL)` accurately without misclassifying non-`*` args as `CountStar`, resolve `ORDER BY` expressions against projected group keys and aggregates before display aliases (rejecting unresolved sort keys fail-closed), return explicit unsupported errors for unsupported distributed shapes (`COUNT(DISTINCT ...)`, `HAVING`, etc.) instead of misleading ownership-change errors, and strictly validate partial-aggregate wire contracts and typed slots before merging.

- [#3654](https://github.com/reddb-io/reddb/pull/3654) [`f4c6908`](https://github.com/reddb-io/reddb/commit/f4c69081257f86f7027882d4752b7be9a1f7799c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Enable transaction-aware compiled typed parameterized INSERT execution inside explicit `BEGIN ... COMMIT` transactions and cache DDL-epoch-validated fast-insert plan tokens on prepared `ReddbStmt` handles without weakening WAL or MVCC durability barriers.

- [#3655](https://github.com/reddb-io/reddb/pull/3655) [`2a37cda`](https://github.com/reddb-io/reddb/commit/2a37cda09f8327298fea2a2d63ab150d31f6c2cc) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix embedded single-file multi-action transaction atomicity by packing multi-action embedded WAL commits into a single checksummed `RDBETXB1` transaction batch envelope per V3 WAL frame, validating the entire envelope and decoding all sub-actions before applying any mutation on replay, preserving backward compatibility with legacy single-action V3 frames, and triggering foreground embedded WAL overflow recovery before background async flushes stall against a full ring.

- [#3644](https://github.com/reddb-io/reddb/pull/3644) [`45a1ccc`](https://github.com/reddb-io/reddb/commit/45a1cccae3a042d539befcf3aadd1c710b77bc1b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate the remaining 16 KiB secondary-index leaf page clone and cold BLAKE3 proof re-hash on warm published point reads via `SecondaryIndexRead::collect_candidates_borrowed` (`BTree::try_visit_keys_from_borrowed` over `PageStore::with_read_page`), with automatic fallback to `SecondaryIndexRead::candidates` for large multi-leaf posting buckets (`M-14` Read Scaling).

- [#3651](https://github.com/reddb-io/reddb/pull/3651) [`2d8d1f9`](https://github.com/reddb-io/reddb/commit/2d8d1f9d85b155667a5112895535860cd38978a2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Enable `LIMIT` and `OFFSET` pagination (and projected group/aggregate `ORDER BY` clauses) on the single-column numeric and elastic grouped aggregate fast path (`B-71a`), applying exact `OFFSET`/`LIMIT` trimming after global sort/merge and materialization-limit enforcement while preserving `HAVING`, `NULL` ordering, negative/overflow sum, and error parity with the generic aggregate executor.

- [#3652](https://github.com/reddb-io/reddb/pull/3652) [`9d0a694`](https://github.com/reddb-io/reddb/commit/9d0a694b70b440e1b1aa86503b8a639527630b59) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce post-publication sparse-delta checkpoint lock holds (`M-14` `c3`) via multi-pass linearizable off-lock catch-up, tail-append index posting bulk inserts, server-scale off-lock headroom pacing, and unconditional checkpoint phase/wait telemetry; fix elastic SQL projection post-checkpoint MVCC GC fallback cliffs and pure-CPU `Yielding` elastic slab freezes (`M-14` `c5`) with full Prometheus `/metrics` attribution.

## 1.62.17

### Patch Changes

- [#3637](https://github.com/reddb-io/reddb/pull/3637) [`1e1101d`](https://github.com/reddb-io/reddb/commit/1e1101d332e0bf2d5f2e0a6aca77a2838e65b307) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accelerate post-publication sparse delta checkpoints and eliminate foreground write stalls by reusing buffered WAL lane readers (`CheckpointWalReader`), staging sparse cold delta validation and secondary-index projection off-lock with coalesced background handoff and headroom pacing, pre-grouping posting plans without per-entry clones, and skipping futile inline B-tree fast-paths on multi-page pure-insert flushes.

- [#3641](https://github.com/reddb-io/reddb/pull/3641) [`074664f`](https://github.com/reddb-io/reddb/commit/074664f06a31d0dc88ed1e8352b93384121159fe) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fuse off-lock first-publication primary and index staging into a single pass, coalesce staged tree and catch-up ownership epochs, and non-blockingly drain the segment mutation journal during off-lock staging so high-concurrency batch write floods converge deterministically without stalling writers or overflowing into synchronous full rebuilds.

- [#3630](https://github.com/reddb-io/reddb/pull/3630) [`05fcf11`](https://github.com/reddb-io/reddb/commit/05fcf1122c8128073d7fc0af6ad5898bb27d67f0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add unified disposable `64 KiB` elastic slab pool (`ElasticSlabPool`) integrated exact-once into `MemoryAccounting`'s authoritative admission ledger (`try_reserve_elastic_accel`, `workingset_refault_file` free-slab-first give-back, incremental off-foreground slab disposal, and strict `0 B` bypass on Serverless / `<= 256 MiB` profiles), and wire journal-repaired narrow SQL projection caching (`ElasticSqlProjectionCache`) with `SnapshotManager::snapshot_covers_count` lock-free visibility proofs and exact-`i128` parallel tile folds for repeated backed `GROUP BY` aggregations.

- [#3635](https://github.com/reddb-io/reddb/pull/3635) [`edbe20b`](https://github.com/reddb-io/reddb/commit/edbe20b3cf99b10d3d19d608870b792695a62cdd) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Extend zero-copy borrowed `RDOC` scanning and morsel-parallel execution (`B-42b`) to resident (unbacked) document collections and resident WAL overlay rows, eliminating per-row JSON re-serialization on HA, Cluster, Serverless, and in-memory document scans while adding safe `B-42c` support for replicated document collections without local contracts.

- [#3638](https://github.com/reddb-io/reddb/pull/3638) [`9d45c45`](https://github.com/reddb-io/reddb/commit/9d45c45efc2867759257c713b9b82de9d8a2006f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix 3-node cluster `async_window` durability propagation and concurrent multi-range KV replication (`B-54` + `B-45b`):

  - Broadcast `SET CONFIG durability.*` runtime updates across cluster peers (keeping non-durability settings node-local) and evaluate `effective_durability_mode()` dynamically on grouped WAL and keyed KV commit paths.
  - Honor per-collection `async_window` durability on cluster hot-mirror batches accompanied by `red.cluster.range_cursor` updates while keeping standalone metadata cursor commits synchronous, and fix a `StoreCommitCoordinator::run_group_commit_loop` handoff-waiter wakeup stall on `next_leader_cond`.
  - Trim `live_coordinator` hot-path contention (`RwLock` fast paths for `mirror_shippers` and `range_write_locks`, nested `range_lsn_counters`, and skipping redundant delete metadata lookups).
  - Prevent cross-range CDC leakage of concurrently replaced/deleted entities from emitting payload-less `Insert`/`Update` records on `execute_local_range_write` (which previously wedged hot-mirror range streams under concurrent multi-range `KV INCR` / `TTL` workloads), use `store.try_get` / `try_get_metadata` for cold-checkpoint safety, and filter cross-range deletes on single-key KV writes.

- [#3634](https://github.com/reddb-io/reddb/pull/3634) [`3e667de`](https://github.com/reddb-io/reddb/commit/3e667dee15ee15dc627fd4dab98d955c0c1b4dbf) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix P0 `B-56` AB-BA deadlock between `vault_publication_lock` and `CollectionContractCache::load_lock`: add a non-blocking `try_lock()` single-flight bypass path (`get_or_load_or_bypass` / `has_foreign_keys_or_bypass`) in `reddb-engine` and enable it in `RedDB::contract_cache_map` / `has_foreign_keys` whenever the current thread already owns `vault_publication_lock`, eliminating `CREATE TABLE` / `CREATE KV` stalls under concurrent metadata readers while preserving full single-flight coalescing for all non-lock-holding reconnect storms.

- [#3636](https://github.com/reddb-io/reddb/pull/3636) [`64d4a30`](https://github.com/reddb-io/reddb/commit/64d4a3005f35e7a9565fd9cf31702d13ff047828) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Replace the global `admission_non_query_bytes` mutex on `try_charge_query_buffer` and the CAS retry loop on `release_query_buffer` with a lock-free 128-byte-padded `admission_committed_bytes` ledger (`M-14` Part 3), keeping query-buffer, mutation-growth, storage-reconciliation, and elastic-acceleration admission strictly linearizable under high multi-core concurrency.

- [#3639](https://github.com/reddb-io/reddb/pull/3639) [`0360f90`](https://github.com/reddb-io/reddb/commit/0360f90c90c1aea2d4042bfa25f51c2c73ef0125) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate 16 KiB page clones and redundant warm BLAKE3 digest recomputations on overflow-chain reads via `PageStore::with_read_page` (plus inline stack cycle tracking for chains up to 8 pages), and bypass full `parse_multi` + autocommit `pending_commit_policies` mutex acquisition in `query_request.rs` for strictly verified single-table PK equality `SELECT` statements (`M-14` Read Scaling).

- [#3629](https://github.com/reddb-io/reddb/pull/3629) [`715e482`](https://github.com/reddb-io/reddb/commit/715e482c41f692bdc070e8973b0bd4ecf1bb2b03) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate cross-core contention and redundant full-page BLAKE3 hashing on verified published point reads (`M-14`): cache page BLAKE3 digests in `OnceLock<[u8; 32]>` with unconditional invalidation across every mutable `Page` accessor (gated by `REDDB_DISABLE_PAGE_DIGEST_CACHE=1`), shard `TreePageStore` proof locks and `KnownDigests` with lock-free sealed hot slots, upgrade `BTree::root_page_id` to `AtomicU32`, eliminate 16 KiB leaf clones in `BTree::cursor_seek` and single-leaf `BTreeCursor::next`, reader-shard `PageCacheShard` locks and global borrowed-page telemetry stripes, track `PageCache::len()` via a 128-byte-aligned O(1) atomic counter (avoiding 128 shard lock acquisitions per read), and reader-shard `SegmentManager::backing`.

- [#3631](https://github.com/reddb-io/reddb/pull/3631) [`932ba15`](https://github.com/reddb-io/reddb/commit/932ba15aa356e4a0cb7e74d57f9a7db67016e439) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate duplicate primary B-tree lookups, per-query global memory-accounting mutex locks, global hash-index map reads, idle MVCC state lock contention, and `Arc::downgrade` weak-refcount RMW bouncing on published point reads (`M-14` Part 2): deliver verified matching entities directly from `RuntimeHashIndex::try_lookup_entities_with` through `FastPointLookupPlan`, add lock-free-fingerprint probe scratch admission in `paged_hash_index`, compare `Weak`/`Arc` source generations by raw pointer without `Arc::downgrade` or eager `SecondaryIndexIdentity` clones in `secondary_index.rs`, and short-circuit `SnapshotManager::{is_aborted, is_active, snapshot_covers_count, row_reserves_unique_key, oldest_active_xid, has_cache_unsafe_active_xids}` via existing `SeqCst`/`Acquire` atomic counts.

## 1.62.16

### Patch Changes

- [#3626](https://github.com/reddb-io/reddb/pull/3626) [`ad943fa`](https://github.com/reddb-io/reddb/commit/ad943fa495703a04105644944ed199278cddb74f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Stage volume-only initial paged table publication off-lock via a coalesced background worker with bounded multi-pass catch-up and structured publication/staging telemetry (`M-14` Stage 1), eliminating foreground `vault_publication_lock` stalls when large tables cross initial disk publication.

- [#3625](https://github.com/reddb-io/reddb/pull/3625) [`8f103c3`](https://github.com/reddb-io/reddb/commit/8f103c3dfe6fe2bf23eac3a07f280db99f5f643a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Extend contended Native KV counter coalescing (`kv_counter_queue`, `B-47`) to paged `OperationalDirectory` WAL stores, TTL-less `KV INCR`, arbitrary `INCR BY n` / `DECR` deltas, and `DurabilityMode::Strict` WAL-backed commits (while guarding pre-checkpoint paged `read_keyed` via the `counter_generation` seqlock, avoiding empty metadata WAL records, and keeping replicated / 3N Cluster writes on their per-key lineage path).

- [#3627](https://github.com/reddb-io/reddb/pull/3627) [`8bd6240`](https://github.com/reddb-io/reddb/commit/8bd6240ba7579891d22bc6f8f2675ad7fa242c85) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Enable sealed-prefix `SqlProjection` and constant-multiplicity multi-device `ClockScheduleProof` across checkpoint and cold reopen (`B-51`), eliminate per-row `UnifiedRecord` secret-scan materialization on untyped/hypertable `GROUP BY` queries, and add hypertable chunk-guided streaming Top-K for unfiltered single-column `ORDER BY ... LIMIT` queries.

- [#3632](https://github.com/reddb-io/reddb/pull/3632) [`839e9e6`](https://github.com/reddb-io/reddb/commit/839e9e609142cb135996146a0cd9ce902b495bb5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix P0 `B-55` AB-BA deadlock on `1P+1R` / `1P+2R` primary DDL (`CREATE KV` / `CREATE TABLE`): switch `reddb-primary-proj`'s `flush_slots_bg()` to non-blocking `vault_publication_lock.try_lock()` and `slots.try_read()` (leaving `slots_dirty = true` when contended) and reply to `ProjectionMsg::Flush` before running opportunistic slot persistence, eliminating lock-order inversion against foreground callers holding `vault_publication_lock` while awaiting `drain_async_projections` / `sync_durable_projections`.

- [#3628](https://github.com/reddb-io/reddb/pull/3628) [`ba33e38`](https://github.com/reddb-io/reddb/commit/ba33e389cd596533b254eb77a80ef9f7f3bb0d60) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix `queue_pending_gauge` Prometheus metrics exposition (`pending_counts_by_group`) to scan both `queue_pending_lc` and legacy `queue_pending` rows across resident and paged `red.queue.meta` storage, deduplicate overlapping message entries, skip MVCC tombstones, remove the unused `save_queue_pending` writer, and strictly assert live/paged `READ -> 1 -> ACK -> 0` transitions in queue lifecycle telemetry tests.

## 1.62.15

### Patch Changes

- [#3619](https://github.com/reddb-io/reddb/pull/3619) [`fbc5952`](https://github.com/reddb-io/reddb/commit/fbc595226052e79985823647ed8a6ca09e9ee979) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Bound untracked memory growth on native KV workloads under bounded disk residency (`B-46`): enforce a budget-scaled byte ceiling (and allocator-pressure retargeting) on retained KV watch payloads in `CdcBuffer`, bypass `PlanCache` for keyed KV/VAULT DSL statements and large mutations so payloads are not retained across 1,000 cached plans, shed resident `KvTagIndex` entries once a bounded KV collection is disk-backed, invoke `checkpoint_before_statement()` across fast-path and direct `KvAtomicOps` writes, and avoid redundant post-write entity clones on non-versioned KV puts.

- [#3621](https://github.com/reddb-io/reddb/pull/3621) [`c7b77e9`](https://github.com/reddb-io/reddb/commit/c7b77e96d4e32b4dd74489f071ad0c98472a08b1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix vector metadata reads, filtering, RLS, IVF search, and clustering after checkpoint and cold reopen on paged collections (`B-50`), and persist vector/document metadata atomically in a single WAL record during `insert_auto_with_metadata`.

- [#3623](https://github.com/reddb-io/reddb/pull/3623) [`f770643`](https://github.com/reddb-io/reddb/commit/f770643dff4cb7416e978a7087086cb1818bba88) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accelerate paged `RDOC` document scans and aggregations (`B-42`) with zero-copy borrowed leaf-batched V14 envelope parsing, single-pass last-wins field resolution, and morsel-parallel scan/aggregate execution over verified resident pages without cloning 16 KiB pages or re-serializing document bodies before predicate filtering.

- [#3618](https://github.com/reddb-io/reddb/pull/3618) [`8225022`](https://github.com/reddb-io/reddb/commit/8225022dd58e8d933f3edf1ffb12cbee617e706e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Unify the `reddb-ffi` SQL transaction connection ID and lock with `primary_session` so `BEGIN` / `ROLLBACK` / `COMMIT` transactions interoperate consistently with `sync.row.v1`, `query.open`, `tx.*`, `get`, `insert`, `reddb_exec`, and prepared statements while preserving concurrent lock-free autocommit execution.

- [#3622](https://github.com/reddb-io/reddb/pull/3622) [`da870c5`](https://github.com/reddb-io/reddb/commit/da870c5cf4ab701e5b4cd01a2b559854e9cf8964) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fuse unversioned Native KV writes (inserts, overwrites, `KV INCR`, and `KV CAS`) with their Primary replication outbox into a single `.rdb` WAL `TxCommitBatch` (dropping `vault_publication_lock` before awaiting `fdatasync`, compacting inner `[Delete, Insert]` transaction members with `RCB1` binary framing, and avoiding redundant per-op pager page flushes under `DurabilityMode::Strict` WAL-backed stores) and route non-catalog DML `ChangeOperation::Transaction` envelopes through the Replica WAL-first `wal_stage.bin` + batched Stage-2 `RRP1` progress path so KV overwrites no longer trigger per-op relay segment creation or O(N^2) manifest rewrites.

- [#3617](https://github.com/reddb-io/reddb/pull/3617) [`9dd0224`](https://github.com/reddb-io/reddb/commit/9dd02245df27b7499518c4c87a6cc644bb53705a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Re-dial replica gRPC channels with fresh DNS resolution and bounded TCP/HTTP2 keepalives on primary disconnects (`B-49`), propagate refreshed channels to `observe_volumes`, and reconcile `pending_ack_lsn` immediately upon reconnect so synchronous `1P+NR` replication recovers automatically across Kubernetes StatefulSet Pod IP rotations without restarting replicas.

- [#3620](https://github.com/reddb-io/reddb/pull/3620) [`e1b84d4`](https://github.com/reddb-io/reddb/commit/e1b84d46895cfdf29fa59e77e45094d706ea0b39) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix `SEARCH SPATIAL BBOX`, `RADIUS`, `WITHIN POLYGON`, and `NEAREST` silently missing paged-out B-tree rows after cold reopen (`B-52`): update `scan_collection_with_candidates` to fetch selective H3 candidate IDs directly across resident overlay and paged backing in ascending `EntityId` order and stream full scans through `SegmentManager::try_for_each_entity`, and resolve document `RDOC` spatial columns in `h3_nearest_candidate_ids`.

## 1.62.14

### Patch Changes

- [#3608](https://github.com/reddb-io/reddb/pull/3608) [`bf544b3`](https://github.com/reddb-io/reddb/commit/bf544b37f403dd8111f80013e023abb1533f1451) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add first-class Dynamic PII Column Masking (`MASKED WITH`), `ALTER TABLE ... ALTER COLUMN ... ADD/SET/DROP MASKED`, durable catalog persistence, column- and table-scoped `GRANT/REVOKE UNMASK` RBAC privileges, and anti-oracle read-path enforcement across `SELECT`, expressions, `WHERE`, `GROUP BY`, `JOIN`, CTEs, and `RETURNING` with zero overhead on unmasked tables.

- [#3610](https://github.com/reddb-io/reddb/pull/3610) [`900159d`](https://github.com/reddb-io/reddb/commit/900159dd80468857abbcd8e98bd642b911657e84) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve undeclared custom fields on `FLEXIBLE` and `DYNAMIC` tables during `SELECT *` point, `IN`, and range-limit fast-path lookups both live and after checkpoint/cold reopen (`B-40`), with zero overhead on columnar rows.

- [#3615](https://github.com/reddb-io/reddb/pull/3615) [`47b6e64`](https://github.com/reddb-io/reddb/commit/47b6e64e6f07631ce438340f013979a63f8063e2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Build and publish paged secondary index trees over existing checkpointed collection bases immediately during `CREATE INDEX ... USING HASH|BTREE` (`UnifiedStore::publish_collection_secondary_indices`), and enable secondary index lookup narrowing for `UPDATE` statements targeting document collections (`DmlTargetScan`), eliminating full-collection cold scans after post-checkpoint index creation.

- [#3612](https://github.com/reddb-io/reddb/pull/3612) [`2c0e7da`](https://github.com/reddb-io/reddb/commit/2c0e7da767fe83e019809779a2b48bda37d78144) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Realign compacted recovery rows from temporary alphabetical recovery schemas onto declared table column schemas during boot (`Segment::compact_recovered_rows`), preserving zero-fallback fast-path point lookups, IN/range queries, updates, and columnar scans after cold reopen.

- [#3602](https://github.com/reddb-io/reddb/pull/3602) [`f0c2b84`](https://github.com/reddb-io/reddb/commit/f0c2b841e51da5cb98a60cdf625797dab57e0262) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Bound checkpoint mutation journal ring-buffer capacity and eliminate 30 s first-publication lock-miss lockout (`B-35c` hysteresis):

  - Compact `GrowingSegment::checkpoint_mutations` before reaching `2 * CHECKPOINT_MUTATIONS_MAX` so the deque capacity never doubles past `2 * CHECKPOINT_MUTATIONS_MAX`, and scale the `checkpoint_journal_complete_suffix_matches_uncompressed_mutation_history` memory-bound assertion to `CHECKPOINT_MUTATIONS_MAX * 96` (`<= 1.5 MiB` at `16_384`).
  - Replace `first_publications` eager attempt consumption with an RAII `VolumeCheckpointTrigger` + `FirstPublicationTracker` (`asked`/`busy`/`installed` telemetry): a `vault_publication_lock.try_lock()` miss backs off with bounded exponential hysteresis (`50 -> 100 -> 200 -> 400 -> 500 ms` cap) without burning one of the 2 real checkpoint attempts or imposing a 30 s lockout.

- [#3611](https://github.com/reddb-io/reddb/pull/3611) [`adc4537`](https://github.com/reddb-io/reddb/commit/adc4537dd76fdfd8ffe0dd5fb19807d23748ea7d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate `1P+2R` synchronous replication stream stalls (`B-39`) and cluster surviving-mirror recovery checkpoint pauses (`B-37` Part 2):

  - **`B-39` (`1P+2R` `ack_n` wave coalescing & zero-stall `StreamWalBidi`):**
    - Remove the `tokio::time::timeout(150 µs)` timer-wheel loop in `StreamWalBidi` (which stalled concurrent 8w waves by 1–2 ms on Tokio's 1 ms wheel), replacing it with a zero-timer cooperative yield and O(1) incremental `take_wal_stream_chunk` length accounting.
    - Offload `StreamWalBidi` inline ACK WAL/spool pruning fire-and-forget behind a single-flight atomic gate (`try_begin_background_prune`) with cached prune env vars and a lock-free stride gate so 30–60 ms `logical.wal` rewrites never block inline binary ACKs (`p99` spikes eliminated).
    - Track active `CommitWaiter` `ack_n` writers lock-free (`0 µs` overhead for 1w serial & Standalone/Cluster) to coalesce concurrent Primary `.rdb` WAL writers into shared `<= 200 µs` / 4 KiB sector waves, and fuse same-wave sibling outboxes into one `wal_buffer` publish -> one `StreamWalBidi` frame.
    - Upgrade replica `wal_stage.bin` to `4 MiB` preallocation with Linux `O_DSYNC` `pwrite` (`write_all_at` gated on `FsProfile::fua_write_through_safe`) and amortize duplicate primary projection syncs to `2,048` records.
  - **`B-37` Part 2 (cluster-wide degraded-range checkpoint deferral):**
    - Add non-blocking `LiveClusterCoordinator::catalog_has_degraded_ranges()` (capped by admitted non-witness data peers so 1-node/2-node clusters never falsely trigger) and wire it into `checkpoint_recovery_pending()` and `ClusterCheckpointWindow` so surviving hot mirrors, owners, and recovering receivers defer `RowCap`/`RepairRowCap`/`LargeDelta`/`AgeCap` while any range is below desired RF, while keeping hard `WalCap` (`256 MiB`) and critical OOM pressure checkpoints immediate.

- [#3613](https://github.com/reddb-io/reddb/pull/3613) [`56bf0f5`](https://github.com/reddb-io/reddb/commit/56bf0f5ef631f395002a67aff8c03c42b23627db) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Replace single-worker serialization in `reddb-ffi` with lock-free concurrent `Arc<RedDBRuntime>` dispatch, a zero-hop stack-headroom guard with a lazy 8 MiB worker pool for small-stack foreign callers, and an additive ABI-v1-compatible binary prepared-statement C API (`reddb_exec`, `reddb_prepare`, `reddb_stmt_*`) with zero-copy borrowed column access; cache per-directory preallocated `fsync` probe results in `fs_probe.rs`, avoid boot-time WAL dirtying on already-bootstrapped embedded single-file reopens, and eliminate duplicate embedded snapshot rewrites in `RedDB::drop()` on clean closes.

- [#3614](https://github.com/reddb-io/reddb/pull/3614) [`006dc51`](https://github.com/reddb-io/reddb/commit/006dc51938dd5cfe39a1be7e9174435d5b160a4f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Route `KV INCR`, `KV DECR`, and `KV CAS` as single-key cluster writes in `LiveClusterCoordinator` so updates route to the range owner and replicate to hot mirrors, and propagate replaced-entity deletions on atomic non-versioned KV replacements so hot mirrors never retain stale rows across live reads or checkpoints.

- [#3604](https://github.com/reddb-io/reddb/pull/3604) [`8c2d155`](https://github.com/reddb-io/reddb/commit/8c2d155340b835ebf31d042e7af1d7edcb2ce858) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate O(N^2) duplicate scans on skewed non-unique `HashIndex` posting lists via 256-entry `TailBoundedPostings` (`max_ever` + `max_outside_last_256`, strictly 16 B inline `CompactPostings` enum, exact `memory_bytes` accounting, zero overhead on sorted B-tree indexes), and fix post-checkpoint cold-row backfill for resident `CREATE INDEX ... USING BITMAP` / replicated index creation on disk-backed collections.

- [#3601](https://github.com/reddb-io/reddb/pull/3601) [`fe120e1`](https://github.com/reddb-io/reddb/commit/fe120e16e32427aac7233bdabe29f90e057edd36) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add Lazy 32-Byte 8-Sided Convex Geo Page-Envelope Pruning (`min/max` on `lat, lon, 2*lat ± lon`) and Existing-H3 Reuse (`H3CellLeafBloom` + `IndexStore` H3 reuse for Document aggregates/scans) wired into `DocBitmapCache` and `SEARCH SPATIAL` on paged Document collections, with hollow-ring/non-selective safe fallback, independent `REDDB_DISABLE_GEO_ENVELOPE=1` rollback switch, and `reddb_geo_envelope_*` `/metrics`.

- [#3606](https://github.com/reddb-io/reddb/pull/3606) [`0c11dd0`](https://github.com/reddb-io/reddb/commit/0c11dd068c4e9715847a6e73e2d37472c00b4f74) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add adaptive tiny/sorted multi-index AND intersection (`IndexStore::intersect_candidates`, `selection/README.md` §3): short-circuit empty inputs, use verified-sorted binary search (`small <= big / 64`) or a stack-only 64-bucket unordered bitset (`small <= 64`, chain `<= 4`) before falling back to admitted 64-bit Roaring bitmaps, and avoid redundant `HashSet` + re-sort roundtrips on equality-only intersections.

## 1.62.13

### Patch Changes

- [#3594](https://github.com/reddb-io/reddb/pull/3594) [`863abc5`](https://github.com/reddb-io/reddb/commit/863abc5ea7e8c9d7a12929ba09207cd1853b2977) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add first-class SQL `STRICT`, `FLEXIBLE` (`SEMI_STRUCTURED`), and `DYNAMIC` schema-mode DDL (`CREATE TABLE ... STRICT|FLEXIBLE`, `WITH (strict|flexible|schema_mode = ...)`, `ALTER TABLE ... SET STRICT|FLEXIBLE|SCHEMA_MODE = ...`), enforce strict column admission on `CREATE INDEX`, preserve custom fields alongside `VIRTUAL` generated columns in `SELECT *` and universal queries, and track observed custom fields durably across paged cold reopens so sparse custom-field predicates evaluate missing fields to `NULL` without masking genuine column typos.

- [#3597](https://github.com/reddb-io/reddb/pull/3597) [`1238827`](https://github.com/reddb-io/reddb/commit/123882726ea85dd4a4c6bea60211b8fafb5513da) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Make `@reddb-io/browser` npm publish idempotent across reruns with per-attempt fresh npm cache integrity checks, and wake non-owner cluster mirror queue waiters immediately on replicated queue message inserts and `QUEUE GROUP SEEK` syncs instead of waiting for the remote poll tick.

- [#3598](https://github.com/reddb-io/reddb/pull/3598) [`ff7a2e5`](https://github.com/reddb-io/reddb/commit/ff7a2e540f8b822b07f90004b954fd6dbee0c54b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add the Serverless Cold-Start Working-Set Warmup Manifest (`M-19`): snapshots top-K SIEVE hot `PageCache` page IDs into a compact CRC32-verified `<db>.warmup` manifest (<= 4 KiB) on checkpoint `sync()` and graceful shutdown, pre-warms them in ascending coalesced batches via `read_stream` (`io_uring` / `preadv`) on cold open with corrupt-manifest safe fallback, `REDDB_DISABLE_WARMUP_MANIFEST=1` rollback switch, and live `reddb_warmup_manifest_*` `/metrics`.

- [#3599](https://github.com/reddb-io/reddb/pull/3599) [`3820ca4`](https://github.com/reddb-io/reddb/commit/3820ca44f8bd2da15e3a42ca3184181e723ef782) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accelerate post-checkpoint backed `GROUP BY` aggregates and cold mixed OLTP workloads (`B-35c`):

  - Add leaf-batched zero-copy projected `GROUP BY` streaming directly over pinned `PageStore::with_read_page` leaves (skipping `RER2` expansion, `UnifiedEntity` decode, and untouched columns, with zero-alloc `&str` probing and `ORDER BY` support).
  - Enable `FastParamUpdatePlan` on tables with unmodified single-column `Hash`/`BTree` secondary indexes, reuse PK lookup candidates when mutation generation is unchanged, and install cold updates via `SegmentManager::update_replacing_backed` (`4x -> 1x` cold B-tree lookup, `0` B-tree lookups under `vault_publication_lock`).
  - Close two concurrent cold-mixed-OLTP visibility races discovered under stress testing: fence resident removal and `backing.removed` recording under `backing.write()` in `SegmentManager::delete` / `delete_batch_between_walks` to prevent dead MVCC predecessor resurrection during backed scans, and ensure `RuntimeHashIndex::unfenced_lookup` and `execute_fast_point_lookup_plan` never return stale empty misses when a concurrent update + MVCC vacuum retires a candidate mid-probe.

- [#3595](https://github.com/reddb-io/reddb/pull/3595) [`804e204`](https://github.com/reddb-io/reddb/commit/804e20498721b8cf1afd2744d4fdd783ff8faffb) Thanks [@filipeforattini](https://github.com/filipeforattini)! - perf(replication,cluster): B-38 pipelined Stage-1 group-commit replica WAL worker + tear-proof zero-rezero ring wrap + fused atomic RRP1 relay seal, and B-37 receiver-side snapshot-install repair_active deferral

- [#3592](https://github.com/reddb-io/reddb/pull/3592) [`15425e4`](https://github.com/reddb-io/reddb/commit/15425e45cd9f6bebc63d285fa19bc8c2fea3f69b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Implement **M-15 Slice 2**: off-lock private WAL framing, single-allocation flat `BulkUpsertEntityRecords` action encoding, and zero-rescan precomputed checkpoint proofs:

  - Add `encode_native_record_with_names_into`, `write_bulk_upsert_action_header`, `PreframedCommitAction`, and `encode_preframed_tx_commit_batch_into` in `reddb-io-file`, producing byte-for-byte identical `TxCommitBatch` WAL frames while precomputing the `[action_len || action_bytes]` `crc32fast::Hasher` off-lock and finalizing under the WAL staging mutex via O(1) `Hasher::combine`.
  - Add `append_paged_entity_records_bulk_action` in `reddb-io-engine` to serialize an entire multi-row batch directly into one contiguous `BulkUpsertEntityRecords` buffer (eliminating `N` per-row `Vec<u8>` allocations) while returning relative row spans.
  - Add `PreparedBulkWalAction` + `CheckpointWalBatch::from_precomputed` + `DurableRows::remember_preparsed` + `bulk_insert_preframed_enqueued` so multi-row parallel batch inserts move action encoding, per-row checkpoint proof CRC32 hashing, and outer WAL payload CRC32 hashing 100% outside `row_constraint_lock`, `vault_publication_lock`, and `WalLaneQueue::pending`.
  - Eliminate intermediate frame allocation and in-lock proof scanning on ordinary `WalLaneQueue::enqueue_commit_actions` (`retain == true`) commits as well.

- [#3593](https://github.com/reddb-io/reddb/pull/3593) [`59a00f7`](https://github.com/reddb-io/reddb/commit/59a00f702fb8b8f8b797b50c4ce93c6dd52c8ff0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add the Frozen RDOC / Document Bitmap-Cache pilot for immutable paged V14 Document collections and live resident/`FrozenOverlay` mutations: trusted leaf-boundary cursor API, three-tier Page-OR + exact presence/non-null masks + bounded `0..=255` numeric bitplanes with graceful `IndexMemory` budget/pressure shedding (`Level 3 -> 2 -> 1 -> 0`), passive repeat/churn admission gate, dense-scan fallback, authoritative RDOC recheck on every surviving candidate, `REDDB_DISABLE_DOC_BITMAP_CACHE=1` rollback switch, and `reddb_doc_bitmap_*` `/metrics` telemetry.

- [#3591](https://github.com/reddb-io/reddb/pull/3591) [`c4835a7`](https://github.com/reddb-io/reddb/commit/c4835a795eb82d69bfc5988b760bb2969e045a33) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add seal-time One-Bit Clock `ClockScheduleProof` fast path for exact sealed TimeSeries `COUNT(*)` under `SqlProjection` (preserving stock frame CRC validation, exact LZ4 fallback on ambiguity/missing/duplicates/sparse gaps, independent memory-pressure eviction, and `REDDB_DISABLE_TS_CLOCK_COUNT=1` rollback switch) and export live `reddb_borrowed_page_*` and `reddb_ts_clock_count_*` telemetry on `GET /metrics`.

- [#3596](https://github.com/reddb-io/reddb/pull/3596) [`875f4ea`](https://github.com/reddb-io/reddb/commit/875f4eac81f9c29ffd3b8c1685ed2c576faf7fde) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Upgrade RedDB's Vector storage & search engine (`M-05` / `M-19`) with native AArch64 NEON SIMD, 4-way cache-tiled batched `f32` distance kernels (`AVX+FMA` & `NEON`, bit-identical per-candidate reduction order), and an exact-reranked `SQ8` scalar quantization cache (~4× memory & bandwidth reduction) with 4-way tiled asymmetric `f32 × u8` SIMD scoring, mathematically provable Cauchy-Schwarz exact-bound pruning (`EXACT` mode), top-`k` overfetch + exact FP32 rerank (`APPROXIMATE` mode), `MemoryPool::IndexMemory` accounting & `AllocatorPressure` shedding, `REDDB_DISABLE_VECTOR_SQ8=1` rollback switch, and live `reddb_vector_sq8_*` + `reddb_vector_simd_kernel_info` `/metrics`.

## 1.62.12

### Patch Changes

- [#3586](https://github.com/reddb-io/reddb/pull/3586) [`0b6201b`](https://github.com/reddb-io/reddb/commit/0b6201b9546c615773eed496c7ea98087f507503) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix `B-35b` 3N cluster background-checkpoint storm during bursts and active repair: raise burst/repair row caps below `CHECKPOINT_MUTATIONS_MAX`, add adaptive post-checkpoint cooldown pacing, separate proactive vs critical (`>= 90%`) `AllocatorPressure` checkpoint triggers (eliminating 5 s static-`IndexMemory` 1-row checkpoint loops while preserving strict OOM safety), and log structured `source`, `threshold`, `repair_active`, and `repair_deferred` on `'background checkpoint completed'`.

- [#3589](https://github.com/reddb-io/reddb/pull/3589) [`219893d`](https://github.com/reddb-io/reddb/commit/219893d44b662997ea478c79d8f3958a86522e52) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate the `B-35a` post-publication standalone batch insert collapse and volume-checkpoint write-amplification storm (`scale=4`):

  - Add O(1) `backing.max_entity_id` high-water-mark tracking (`BTree::last_key`, `CollectionRead::max_entity_id`, `BackingRead::max_entity_id`) so `SegmentManager::bulk_insert_with_mode`, `reject_backing_duplicate`, and `sparse_cold_row_tree` elide redundant published data B-tree seeks for append-only entity IDs strictly above the published base.
  - Add conservative lock-free 8-byte key envelope tracking (`OverlayI64Bounds`) and off-lock Phase-1 published-base PK prechecking (`PublishedPackedPrecheck`, `SortedProbe::has_prefix`, `SecondaryIndexRead::any_digest_present_sorted`) so post-checkpoint and cold-reopened multi-row batches never serialize `row_constraint_lock` across SHA-256 + B-tree probes or pin index `Arc<BTree>` handles across checkpoints.
  - Eliminate per-row `Vec<(String, Value)>` clones in columnar paged B-tree and paged HASH overlay batch inserts (`index_entity_insert_columnar_batch`, `BtreeProjection::project`).
  - Raise `DELTA_CHECKPOINT_ROWS` from `4,096` to `12,288` (75% of `CHECKPOINT_MUTATIONS_MAX`) to amortize random-key secondary-index leaf rewrites and DWB flushes across 3x as many rows while keeping a 4,096-row statement margin.

- [#3578](https://github.com/reddb-io/reddb/pull/3578) [`abbaae3`](https://github.com/reddb-io/reddb/commit/abbaae36fa0a565429c0ea17917dbd3c61e1f68c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - M-15 Slice 0 engine immutable read & checksum optimization:

  - Specialize read-only B-tree descent (`BTree::find_leaf_page`) so `BTree::get`, `BTree::get_with_budget`, `SortedProbe::get` (`leaf_for`), and `BTree::cursor_seek` reuse the already-fetched (and BLAKE3 proof-verified) leaf page instead of discarding it and immediately re-reading the same page ID, preserving full page proofs, read budgets, Lehman-Yao right-links, 32-hop root retry, and corrupt-cycle rejection.
  - Eliminate the 16 KiB stack scratch copy in `Page::verify_checksum` and `pager_zone_migration::page_checksum_valid` by streaming the canonical 32-byte zeroed-checksum header + borrowed tail via `reddb_file::paged_page_checksum_parts`.
  - Fix `runtime::paged_btree_index::tests::range_reads_do_not_wait_for_the_publication_lock` warmup query to exercise the result-cache format fence cleanly alongside the zero-cache literal PK point-lookup fast path.

- [#3588](https://github.com/reddb-io/reddb/pull/3588) [`1e6f9bc`](https://github.com/reddb-io/reddb/commit/1e6f9bc6581a387d458a85b61215b6127b6dd626) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Implement `M-15` Slice 1 zero-copy borrowed `PageCache::with_page::<R>` / `Pager::with_read_page::<R>` hot read hits across `PageStore`, Merkle-proof `TreePageStore`, native `Pager`, and `BTree` interior descents + inline leaf lookups (`get_with_budget`), eliminating 16 KiB `Page::clone()` copies on hot cache hits with an independent `REDDB_DISABLE_BORROWED_PAGE_HITS=1` rollback switch and `borrowed_page_stats_snapshot()` telemetry.

- [#3582](https://github.com/reddb-io/reddb/pull/3582) [`8e40a67`](https://github.com/reddb-io/reddb/commit/8e40a67c539c8ecaf2fb98cbeafeaa4dd27505b8) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Implement M-17 Query/HTAP columnar batch optimizations: Polars-style lazy decoding / late materialization (`SelectionVector` + `column_batch_from_block_lazy`, wired into `morsel_scan_and_aggregate_blocks`), dense direct-address group accumulators (`Int64`, `Bool`, zero-clone `Text` dictionary, and `DictEncodedColumn` up to `65,536` slots with automatic hash-map fallback), exact Top-K block occlusion culling (`batch_top_k_with_zones` & `columnar_top_k_blocks` preserving SQL tie-breaking and `NULLS FIRST/LAST`), and clean up a `clippy::let-and-return` warning in `reddb-file/src/write_governor.rs`.

- [#3587](https://github.com/reddb-io/reddb/pull/3587) [`593fb4f`](https://github.com/reddb-io/reddb/commit/593fb4fc909735687a2ad6db6bf79bfef8f9d158) Thanks [@filipeforattini](https://github.com/filipeforattini)! - perf(replication,cluster): M-07 Part 7 eliminate B-36 quadratic replica relay rewrites with preallocated wal_stage.bin + 56-byte RRP1 stage bookmarks, zero-alloc Stage-1 RCB1 validation + async primary slot flushes, and resilient mirror backfill delta retries

- [#3585](https://github.com/reddb-io/reddb/pull/3585) [`66b9412`](https://github.com/reddb-io/reddb/commit/66b9412ce24cc1f5be2b80a8f00ea4edd152fd0b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Selection Pilots 1 & 2 (`selection/README.md` §1–§2):

  - Graph bidirectional shortest path (`runtime/search_graph/pathfinding.rs`): keep oriented numeric `EntityId` endpoints (`NumericPathEdge`, 48 B vs 80 B) during indexed BFS traversal and defer decimal string formatting until `join_paths` returns the winning path, preserving exact path order, tie-breaking, weight bits, `nodes_visited`, RLS, work budgets, and peak output memory admission while slashing hub endpoint conversions and predecessor memory charge.
  - Secondary hash index (`storage/unified/hash_index.rs`): add cache-line-padded, relaxed-atomic passive off-lock skew telemetry (`hash_index_many_posting_skew_snapshot`) sampling `CompactPostings::Many` posting-length distribution, duplicate rate, and out-of-order ID lag strictly outside shard write locks with zero behavior or layout change.

- [#3583](https://github.com/reddb-io/reddb/pull/3583) [`0ca3e4f`](https://github.com/reddb-io/reddb/commit/0ca3e4fa08df954136d8845b890bde4eca09289c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - M-18 Slice 2 deterministic failure-simulation histories (`B-33a` sparse checkpoint & `B-34` lookup across checkpoint) plus concurrent-UPDATE fast-lookup linearizability fix:

  - `B-33a` (`checkpoint_wal.rs`): channel-controlled reversed `B -> A` delivery into `WalRowReferences::remember` (same-generation, across a generation cut with old high offset vs new low offset, and cross-lane isolation proving offsets from different lanes are never compared as a global clock), end-to-end held old MVCC snapshot across update/reclaim/sparse-checkpoint/prune/reopen, authoritative `ReplaySchedule` check, and negative-control test doubles (`ReversedOrdering` + `GlobalCrossLaneClock`) that trip the oracle.
  - `B-34` (`impl_fast_path.rs`): per-instance lock-free `#[cfg(test)]` cut-points (`CandidateReady`, `ResidentMiss`, `BeforeBackingRetry`) via `ChannelSimController`, exercising real checkpoint transitions from growing/sealed to paged backing, separate `ResidentMiss` (concurrent `UPDATE` + checkpoint) and `BeforeBackingRetry` (concurrent `DELETE` + checkpoint) interleavings, absent keys, cold reopen, full row+version+`rid` oracle parity, and negative controls (stale pre-loop `has_backing` skip + swapped row).
  - Fix concurrent-UPDATE phantom-miss linearizability bug in `execute_fast_point_lookup_plan`: require `candidates.is_empty()` before treating an empty `attempt == 0` unique-index probe as a clean read so a candidate superseded by a completed concurrent `UPDATE` retries `attempt == 1` cleanly.

- [#3580](https://github.com/reddb-io/reddb/pull/3580) [`7fc3284`](https://github.com/reddb-io/reddb/commit/7fc32844514e1ff1b3a2cec5da993a0bea77ee4a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add staggered 2-admission refault hand-rewind guard to `PageCacheShard` (`page_cache.rs`) strictly under the existing eviction `hand` lock (zero hit-path writes, `BufferAccessStrategy` bulk-ring isolated, `REDDB_DISABLE_SIEVE_REFAULT_REWIND=1` rollback switch, and `hand_rewinds`/`refault_rewind_hits` telemetry counters on `CacheStats`) so SIEVE recovers immediately from working-set shifts without losing scan resistance.

- [#3574](https://github.com/reddb-io/reddb/pull/3574) [`75edcf1`](https://github.com/reddb-io/reddb/commit/75edcf1c89fc4b77344f19bf366b1ff9c72a9fc4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wire `HardwareEnvelope` Big-RAM page-cache construction sizing (`45%` on `4–16 GiB`, `65%` on `>= 16 GiB`, with explicit `with_cache_pages` override preservation, ADR 0073 budget caps, and `REDDB_DISABLE_AUTOTUNED_PAGE_CACHE_BUDGET=1` rollback switch) directly into `PageCache` construction, wire `HardwareEnvelope`'s PG 19 `readahead_distance`/`combine_distance` cold-scan read-stream config and zero-lock hot-hit decay callback into native `Pager` reads, and export live `reddb_read_stream_*` backend counters on `/metrics`.

- [#3576](https://github.com/reddb-io/reddb/pull/3576) [`ef3ff9c`](https://github.com/reddb-io/reddb/commit/ef3ff9cfec3b47dfe8f6960a16bd5f76de6f7369) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wire `TransactionAdmissionGate` and `PreAuthAdmission` (`execution_admission.rs`) with a lock-free uncontended fast path across HTTP (`/query`, `/v1/query`, `/health`, `/metrics`, login/TLS), PGWire (startup handshake, autocommit queries, and deadlock-free explicit `BEGIN..COMMIT` transactions), and RedWire (handshake, queries, DML, and explicit transactions), export live `reddb_execution_admission_*` / `reddb_admission_*_admitted_total` `/metrics` counters, and add the independent `REDDB_DISABLE_EXECUTION_ADMISSION_GATE=1` rollback switch.

- [#3584](https://github.com/reddb-io/reddb/pull/3584) [`56827e2`](https://github.com/reddb-io/reddb/commit/56827e29c85dd5943936f40b6a10f5338cd36be2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wire `write_governor`, `BufferAccessStrategy` scan rings (`BulkRead` / `BulkWrite`), and PMD-safe `pagegive` into production pager, B-tree scan/bulk-load, OOM rescue, and L1 blob-eviction paths with independent rollback switches (`REDDB_DISABLE_WRITE_GOVERNOR`, `REDDB_DISABLE_SCAN_RING_STRATEGY`, `REDDB_DISABLE_PAGEGIVE`), live `/metrics` telemetry, and Google Maven Central mirrors for Java/Kotlin Gradle driver builds.

## 1.62.11

### Patch Changes

- [#3567](https://github.com/reddb-io/reddb/pull/3567) [`34257c9`](https://github.com/reddb-io/reddb/commit/34257c92440599fda37625f75ea640aed681557c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix P1 `B-33` sparse-checkpoint WAL record mismatches and dead MVCC version accumulation under high-churn `UPDATE` / `ON CONFLICT DO UPDATE` workloads: record paged WAL checkpoint proofs atomically under `vault_publication_lock` at enqueue time (with monotonic offset protection in `WalRowReferences::remember`, `immutable_paged_base()` tracking in `row_publication.rs`, and canonical post-update entity WAL encoding in `stage_range_cursor` / `try_set_key_value_pairs`), enable automatic MVCC history reclamation with bounded pre-checkpoint bursts for `Cluster` and `Serverless` deploy profiles alongside `Embedded`, and restore `checkpoint_before_statement` volume-checkpoint checks on fast literal/parameterized batch insert paths.

- [#3569](https://github.com/reddb-io/reddb/pull/3569) [`68d3285`](https://github.com/reddb-io/reddb/commit/68d32857d6ecafb231aa1880c72e88e91d31a35a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up disposable PGO Pass-1 instrumentation builds in `release.yml` by compiling Pass 1 with `lto=false`, `codegen-units=16`, and `opt-level=2` while keeping Pass 2 `--profile release-pgo` (`opt-level=3`, `lto="fat"`, `codegen-units=1`) untouched.

- [#3571](https://github.com/reddb-io/reddb/pull/3571) [`6ee807c`](https://github.com/reddb-io/reddb/commit/6ee807c18d7ff8f019686eedce282a0d932dae42) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix small-capacity `PageCache` sharding (`capacity` in `1..=7`): choose the largest power-of-two divisor of normalized capacity (`1 << cap.trailing_zeros()`, with `0 -> 1` normalization) instead of clamping a power-of-two shard count to non-power-of-two capacities (`3, 5, 6, 7`), eliminating unreachable shards and spurious evictions on contiguous windows while keeping `>= 8` sharding unchanged.

- [#3573](https://github.com/reddb-io/reddb/pull/3573) [`e403eb2`](https://github.com/reddb-io/reddb/commit/e403eb2f791f70cfb76e19aa6fd8f90a43e8991b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - M-14 Pillar 1 multi-core scaling overhaul for standalone Point Reads, Mixed OLTP 75R/25W, Single Writes, and Batch 100/tx inserts:

  - Shard `RuntimeHashIndex`'s paged `OverlayHash` into 64 × 128-byte cache-padded shards with inline single-ID postings and seqlock generation safety, eliminating the pre-checkpoint `vault_publication_lock` fallback, SHA-256 hashing, and entity clones on persistent standalone point reads and unifying `FastPointLookupPlan`, `FastParamUpdatePlan`, `SinglePkStripePlan`, and parallel batch inserts across both persistent (paged) and in-memory tables.
  - Replace single-line `RwLock` on `SegmentManager` growing/sealed/retired segments with 16-slot 128-byte cache-padded `ShardedRwLock<T>`, upgrade `ShardedHashIndex` to 64 × 128B shards, and add `Weak`-backed thread-local plan caches + atomic fast checks eliminating all 17 global `RwLock::read()` acquisitions per point read.
  - Add `FastParamUpdatePlan` (parameterized & literal single-PK `UPDATE`) releasing `vault_publication_lock` before `fdatasync`, publishing `new_id` before commit and retiring `old_id` after for zero empty-window reads, and routing zero-window NVMe updates off serial `RowPublicationQueue`.
  - Add lock-free-prep parallel multi-row batch insert (`try_create_rows_batch_columnar_parallel` + `bulk_insert_preserialized_enqueued` + `FlatIdRun` multi-run flat storage), moving row normalization, intra-batch uniqueness, entity construction, and WAL record serialization outside `row_constraint_lock` and `vault_publication_lock`.

- [#3565](https://github.com/reddb-io/reddb/pull/3565) [`352ced7`](https://github.com/reddb-io/reddb/commit/352ced7765ccb8ffaaf41fc5179890bdefe61bab) Thanks [@filipeforattini](https://github.com/filipeforattini)! - M-14 Pillar 4 Lock-Free Atomic Sharded `PageCache` & Big-RAM `HardwareEnvelope` Auto-Scaling: upgrade `PageCache` to scale up to 64–128 `#[repr(align(128))]` shards with exact capacity distribution, replace `std::sync::RwLock`/`Mutex` with 128-byte-isolated `parking_lot` locks, add 64-bit packed `(tag, visited, generation)` atomic slot state with zero-RMW read-before-write `mark_visited` and 8-way thread-striped `hits`/`misses` counters (preserving `BufferAccessStrategy` rings), and scale `HardwareEnvelope` / `BudgetSharePolicy` smoothly on `>= 4 GiB` servers up to 65% `PageCache`, 15% query/L2 cache, and 10% (`<= 2 GiB`) replication WAL buffer while keeping `< 4 GiB` / Serverless deployments razor-lean.

- [#3568](https://github.com/reddb-io/reddb/pull/3568) [`97bb399`](https://github.com/reddb-io/reddb/commit/97bb399bd77b013510041cd9682b06d32e532e2b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add morsel-driven parallel vectorized HTAP execution (`M-14` Pillar 5 / `B-14`) across `effective_vcpus` (`1..=32`) with stress-first `HardwareGovernor` coupling (`workers = 1` under `Yielding` or `< 8,192` rows), zero-copy work-stealing morsels in batch/columnar scans, and parallel work-stealing RDCC/radix SQL aggregations.

- [#3566](https://github.com/reddb-io/reddb/pull/3566) [`1a7f978`](https://github.com/reddb-io/reddb/commit/1a7f978b4b1a54ce1570109d5ed5c300345ee76a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Harden Sharded Cluster hot-mirror backfill (`B-33`), automatic failover timing (`B-11`), and dynamic Linux PGO builds: use `MIRROR_DELIVERY_TIMEOUT` (30s) on cutover and position-based WAL-apply RPCs instead of the 5s foreground RPC timeout, add a 4-round unlocked pre-cutover WAL-delta convergence loop inside `replace_hot_mirror` so concurrent writes converge cleanly before the locked cutover without discarding completed snapshots, raise `RecoveryWal` retention ceilings to `16,384` records / `16 MiB`, charge heartbeat/election work against `tick` in `run_supervisor_loop` for all `ShardedCluster` nodes to eliminate election overshoot and dead-peer heartbeat drift, and ensure `llvm-tools-preview` is installed on the active `rust-toolchain.toml` sysroot before merging dynamic Linux PGO profiles in `release.yml`.

- [#3570](https://github.com/reddb-io/reddb/pull/3570) [`fc74f3e`](https://github.com/reddb-io/reddb/commit/fc74f3e3d5c4f8bffce5673b9e6d6c1d1a340092) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accelerate Primary+Replica replication (`M-07` Part 6A) and harden async projection error recovery: introduce `RCB1`-prefixed compact binary `ChangeRecord::encode_compact()` transparently decoded by `ChangeRecord::decode()` (eliminating JSON + 2x hex expansion across Primary outbox, `wal/<seg>`, `logical.wal`, gRPC `StreamWalBidi`, Replica `wal_stage.bin`, and relay segments), add adaptive `has_inflight_primary_outboxes()` wave coalescing (up to 150 us when concurrent writers share a `.rdb` WAL fsync, 0 us for lone writers) + 64-slot channel in `start_wal_stream_sender`, raise Replica relay coalescing ceilings (`64` records / `64 KiB`) and `wal_stage.bin` truncation threshold (`16 MiB`), coalesce Stage-2 `PipelinedReplicaApplier` writes (3 ms / 64 records, 512-slot channel, non-blocking `stage_wal.try_lock()`, lock-free `WAIT FOR LSN` immediate wakeup), and latch background `PrimaryProjectionWorker` I/O errors with `ActiveWalStreamGuard` gating so failed projections always reconcile in exact LSN order.

- [#3577](https://github.com/reddb-io/reddb/pull/3577) [`01bc0b1`](https://github.com/reddb-io/reddb/commit/01bc0b1c4b6294fc4e8567adaedecf0f184f3337) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fuse autocommit Primary multi-row columnar batch `INSERT`s (`M-07` Part 6B) with their `RBO1`/`RCB1` replication outbox into ONE atomic `.rdb` WAL `TxCommitBatch` and ONE coalesced `fdatasync` on top of `M-14` Pillar 1's lock-free parallel preparation (`try_create_rows_batch_columnar_parallel`), eliminating the second `.rdb` WAL `fdatasync`, double entity serialization, and `row_constraint_lock` hold across disk flush while preserving Standalone parallel batch inserts unchanged.

- [#3575](https://github.com/reddb-io/reddb/pull/3575) [`1d4613e`](https://github.com/reddb-io/reddb/commit/1d4613ebc9e92ed2ecb246fb066690e7a5eda90f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add `M-18` Slice 1 crate-private `#[cfg(test)]` deterministic failure-simulation controller (`deterministic_sim.rs`) with per-instance hooks (zero production overhead, zero global state, zero sleeps), plus deterministic `B-32` mirror durability/retry and `B-33b` multi-actor backfill cutover histories, reference oracles, authoritative replay verification, and negative controls.

- [#3572](https://github.com/reddb-io/reddb/pull/3572) [`29cddd5`](https://github.com/reddb-io/reddb/commit/29cddd5c42c3f9b7cecd3d03f1e1c30e44d8d317) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Implement PG 18/19-style B-Tree Skip Scan across both resident (`SortedCompositeIndex`) and durable disk-paged (`RuntimeBtreeIndex`) composite B-tree indexes. Queries omitting leading or intermediate composite index columns (such as `WHERE b = ?`, `WHERE b BETWEEN ? AND ?`, `WHERE a BETWEEN ? AND ? AND b = ?`, `WHERE a IN (...) AND b = ?`, or 3-column `WHERE a = ? AND c = ?` including nullable leading columns) now hop over distinct prefixes in `O(D * log N)` instead of scanning `O(N)` rows, with a stress-first prefix-cardinality cost guardrail and `index_skip_scan` visibility in `EXPLAIN`.

## 1.62.10

### Patch Changes

- [#3559](https://github.com/reddb-io/reddb/pull/3559) [`c9bcff7`](https://github.com/reddb-io/reddb/commit/c9bcff798c07c98bdb1286e14d180e26ba075318) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix `QUEUE GROUP CREATE` and `QUEUE GROUP SEEK` in Sharded Cluster mode: route `GroupCreate` as cluster DDL so consumer groups replicate idempotently to all data peers, execute `GroupSeek` authoritatively on the queue's range owner under the owner fence and broadcast the resolved deterministic position watermark to all peers (eliminating `commit_uncertain: range WAL captured 0 of 1 affected rows`), and preserve `known_ddl_sqls` on non-`DROP` DDL broadcasts so `CREATE QUEUE` stays cached for bootstrapping/rejoining nodes.

- [#3560](https://github.com/reddb-io/reddb/pull/3560) [`3c0e47a`](https://github.com/reddb-io/reddb/commit/3c0e47ac83196fca9d2bc7680b532888c518c106) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add Clean-Room Profile-Guided Optimization (PGO) + `[profile.release-pgo]` (`opt-level = 3`, `lto = "fat"`, `codegen-units = 1`, `strip = "symbols"`) for Linux release server binaries (`linux-x86_64`, `linux-aarch64`, `linux-x86_64-static`, `linux-aarch64-static`) via `scripts/ci/pgo-train.py`, while keeping ESP32 `nano`, browser WASM, `reddb-io-ffi`, and `red_client` untouched, and add transient Maven Central retry/backoff to Java/Kotlin Gradle native driver tests.

- [#3561](https://github.com/reddb-io/reddb/pull/3561) [`f026333`](https://github.com/reddb-io/reddb/commit/f026333fb5c479c45b3ee5b63b114bfc4e5ea87c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accelerate Primary+Replica replication (`M-07` Part 5): publish outbox-backed Primary logical records directly into `wal_buffer` and wake `StreamWalBidi` immediately while offloading duplicate `wal/<seg>` + `logical.wal` projection writes and amortized `sync_data()` barriers to an ordered background projection worker (`PrimaryProjectionWorker`); add a sequential `RRW1` CRC-protected `ReplicaStageWal` (`wal_stage.bin`) and 2-stage pipelined multi-thread `StreamWalBidi` replica loop (`PipelinedReplicaApplier`) that emits inline binary `WalStreamBidiAck { durable_lsn }` immediately after sequential staging `fdatasync` while coalescing and applying batches into `.rdb` and waking `LsnWaitRegistry` (`WAIT FOR LSN`) in parallel, with full crash and failover-promotion replay recovery inside `validate_replica_relay_history`.

- [#3562](https://github.com/reddb-io/reddb/pull/3562) [`04deccf`](https://github.com/reddb-io/reddb/commit/04deccf56690365f1c6882344119f258a7b87128) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix P0 `B-34` checkpoint visibility race & ship Wave 5G Mixed OLTP / Batch throughput fixes: eliminate the stale `has_backing` TOCTOU race in fast point/IN/range lookups across concurrent resident-to-backed checkpoints (plus `Acquire` idle-state hardening on `fresh_read_snapshot_arc`), replace `block_in_place` in RedWire's direct loop with non-blocking inline point-select + `spawn_blocking` offload, replace the table-wide `__table_rmw_update__` mutex with a shared/exclusive update-table gate enabling parallel distinct-PK `UPDATE` `fdatasync` coalescing, defer multi-row batch `fdatasync` outside `row_constraint_lock`, support multi-row parameterized `INSERT` on `FastParamInsertPlan`, and reuse a single `StorageValueWriter` across bulk-insert entity serialization.

- [#3563](https://github.com/reddb-io/reddb/pull/3563) [`5ced074`](https://github.com/reddb-io/reddb/commit/5ced07463b1d24197e7bcf1ba6de8af0dc62719b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wave 6A Cold-Scan Prefetch: add PG 19-style split `readahead_distance` / `combine_distance` read-stream engine (`reddb_file::read_stream`) with exponential cold-miss ramp-up, buffer-pool hit / random-jump decay, 128 KiB contiguous run coalescing, and pure-Rust Linux `io_uring` batched `IORING_OP_READ` / `IORING_OP_FADVISE` with automatic `preadv` / `posix_fadvise` / macOS `F_RDADVISE` / portable fallback; auto-tune `readahead_distance` and `combine_distance` in `HardwareEnvelope` / `AutoTuningPlan` (with live `HardwarePosture::Yielding` throttling) and wire adaptive coalesced prefetch & batched cold-scan reads into `Pager`.

## 1.62.9

### Patch Changes

- [#3555](https://github.com/reddb-io/reddb/pull/3555) [`4c5cc7c`](https://github.com/reddb-io/reddb/commit/4c5cc7cdd96336bc28c3370a3db863068e997a62) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix P0 cluster SIGKILL mirror linearizability regression in `handle_replicate_range_stream_batch`: enforce `range_install_incomplete` -> `SnapshotInstall::NeedsReset` before admitting live `ReplicateRangeStream` frames onto a restarting mirror, enforce per-mirror monotonic `(state.last_epoch, state.last_term)` authority fencing, enter `LocalExecGuard`, hold canonical `(collection, range_id)` `mirror.state` guards across `apply_range_batch_staged` and the coalesced `DeferredFsyncScope` `fdatasync`, and retain applied WAL synchronously in LSN order before emitting durable stream ACKs.

- [#3550](https://github.com/reddb-io/reddb/pull/3550) [`3b44d9a`](https://github.com/reddb-io/reddb/commit/3b44d9a9599b084d1de922adf48d5775e8fa9b7e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add PostgreSQL 19-style `LsnWaitRegistry` (`crates/reddb-server/src/replication/lsn_wait.rs`) and `RedDBRuntime::wait_for_lsn`, replacing broad `Condvar::notify_all()` broadcasts on replica replay with a lock-free `AtomicU64 min_waited_lsn` fast path and binary min-heap targeted wakeup (O(log W), zero thundering herd, and zero-lost-wakeup `SeqCst` ordering across concurrent waiters, timeouts, term changes, and online rebootstraps).

- [#3553](https://github.com/reddb-io/reddb/pull/3553) [`d536500`](https://github.com/reddb-io/reddb/commit/d5365000b88d0b4081d273782f247bf13e88c104) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wave 5F-C Stress Overload Admission & Reconnect-Storm Shield: add FIFO transaction-grain admission permits (`TransactionAdmissionGate` / `TransactionPermit`, auto-sized from `HardwareEnvelope` with reserved admin/health bypass slots to eliminate admission-vs-lock-inversion deadlocks under 100–1000 concurrent clients), add a bounded pre-auth reconnect-storm handshake queue (`PreAuthAdmission` + `OverloadReason::{TransactionQueueFull, PreAuthStormShed}`), upgrade `CollectionContractCache` with single-flight cold-start/post-DDL rebuild coalescing, add a shared immutable `Arc` L2 catalog/schema descriptor cache with per-key single-flight build locks (`SharedSchemaL2Cache`), and export live admission shield counters on `/metrics`.

- [#3554](https://github.com/reddb-io/reddb/pull/3554) [`62ef569`](https://github.com/reddb-io/reddb/commit/62ef569c7df65712a131dbcfbe3a1779fc6037eb) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wave 5F-B extreme-stress engine core: pipelined `XLogFlush` handoff+absorb group commit, 128-byte aligned cross-core atomics with lock-free idle MVCC snapshot reuse, adaptive `8→64 KiB` / `16 KiB` `FRAME_KEEP` direct wire framing, `!needs_drop` `BumpArena` (`keeper_base`), PostgreSQL-style `BufferAccessStrategy` (`256 KiB` bulk-read / `16 MiB` bulk-write) page-cache rings, and `mimalloc` (`no_thp`) global allocator for the `red` binary.

- [#3549](https://github.com/reddb-io/reddb/pull/3549) [`60ae15c`](https://github.com/reddb-io/reddb/commit/60ae15c9c38785fc5396828f14e1b8085d9c6e30) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wave 5F-A (`M-12B`) Extreme-Stress Memory & Dirty-Page Governor: upgrade shared `MemoryAccounting` pool atomics to `#[repr(align(128))]` with per-thread `1 MiB` `LEDGER_SLACK` batching (`charge_batched` / `release_batched` / `ThreadLedgerGuard`), add a process-wide bulk-write dirty-page governor (`reddb_file::write_governor`, Linux `sync_file_range(SYNC_FILE_RANGE_WRITE)` kicks + ceiling backpressure, zero-cost no-op on non-Linux and ESP32 `nano`), add a PMD-safe `MADV_DONTNEED` page give-back utility (`reddb_file::pagegive`, splitting whole 2 MiB PMDs at 1 MiB to mitigate CVE-2026-74674), add a pre-touched emergency OOM `Rescue` reserve & per-statement condemnation hook (`utils/oom_rescue.rs`) wired into `HardwareGovernor`, and export live write-governor, ledger-flush, and OOM-rescue counters on `/metrics`.

## 1.62.8

### Patch Changes

- [#3547](https://github.com/reddb-io/reddb/pull/3547) [`dfe0ccc`](https://github.com/reddb-io/reddb/commit/dfe0ccc6a9b317ad45524d79beef1cdcb152a636) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Remove dev-only `futures_util` import from `supervisor_service.rs` (using zero-dep biased `tokio::select!` for non-blocking `ReplicateRangeStream` frame draining), unlock zero-parse cluster fast paths (`try_fast_param_insert`, `try_fast_literal_batch_insert`, and cached `FastParamInsertPlan`/`FastPointLookupPlan`/Express-KV shard-key classification) inside `LocalExecGuard` while preserving single-flight read coalescing, hedged read reassignment, and CDC mirror capture, and encode hot-mirror `RangeCursor` records as compact binary `Value::Blob` (27/59 bytes, backwards-compatible with legacy text) with an O(1) `EntityId` cache in `UnifiedStore` (M-08 Part 3B).

- [#3546](https://github.com/reddb-io/reddb/pull/3546) [`7052b50`](https://github.com/reddb-io/reddb/commit/7052b50f964a9823aa0cb5f3736a356abd3ba96c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add direct zero-allocation `ColumnarRow -> TOON / TOONL` serialization (`M-13A`) for HTTP `/query` & `/v1/query` (`Accept: text/toon`, `Accept: application/toonl`, `X-RedDB-Format`, `?format=`) and MCP `TOON-RPC` (per-call `format` argument on `reddb_query`, `initialize` `capabilities.experimental.toon` session negotiation, and HTTP `/mcp` / `/v1/mcp` header negotiation), streaming directly through the budget-admitted query buffer without intermediate `JsonValue` DOM construction.

## 1.62.7

### Patch Changes

- [#3536](https://github.com/reddb-io/reddb/pull/3536) [`d76ebf7`](https://github.com/reddb-io/reddb/commit/d76ebf75faaef24a2c945c46bba85d52fbc9b53a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Expose distinct replica readiness/lag/resync/halted states on `/health/ready` returning HTTP 503 when apply is halted or diverged (B-08), and add true sharded-cluster readiness telemetry (`ClusterReadinessSnapshot` covering quorum lease, catalog version, range counts, and incomplete snapshot installs) returning HTTP 503 while local range installs are incomplete or quorum lease is unavailable (B-09).

- [#3542](https://github.com/reddb-io/reddb/pull/3542) [`cd6edfd`](https://github.com/reddb-io/reddb/commit/cd6edfdc90965fad75776fed96e3c6a589d3e8dc) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Route RedWire `QueueSubscribe` and live `QUEUE READ ... WAIT` group resolution and claims through the cluster coordinator on non-owner cluster nodes, short-circuit `COUNT 0` validation probes without lock or WAL overhead, and bound empty subscription parks with an adaptive remote-wake horizon (`2ms`–`50ms`) plus immediate local push wakeups so cross-node binary queue streaming works seamlessly on sharded clusters.

- [#3540](https://github.com/reddb-io/reddb/pull/3540) [`87dbc32`](https://github.com/reddb-io/reddb/commit/87dbc32903e1ecd271cf66d2244a9786fbe586fb) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate Primary double `.rdb` WAL fsyncs on autocommit single-row inserts by fusing the data row and `RBO1` replication outbox into one atomic `TxCommitBatch`, and store replica relay manifests and pending tails as raw `Value::Blob` (with automatic C3 TOAST compression) to cut replica write amplification.

- [#3543](https://github.com/reddb-io/reddb/pull/3543) [`fe6a330`](https://github.com/reddb-io/reddb/commit/fe6a330c78b21051727ea00bf3003ed65d0cab21) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add bidirectional binary WAL replication streaming (`StreamWalBidi`) carrying inline binary replica ACKs on the same HTTP/2 stream (eliminating per-batch unary JSON `AckReplicaLsn` RPCs with automatic fallback for older primaries), configure 16 MiB / 4 MiB HTTP/2 windows on replica channels, and fix double-syncing in primary logical WAL projection flushes.

- [#3541](https://github.com/reddb-io/reddb/pull/3541) [`76e40a9`](https://github.com/reddb-io/reddb/commit/76e40a9572355663ab7404818d86b8c6d851f6ca) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Replace serial 1-in-flight per-range hot-mirror unary RPCs with a persistent pipelined bidirectional `ReplicateRangeStream` multiplexed per peer (up to 64 in-flight frames, automatic unary fallback for rolling upgrades), raise Tonic HTTP/2 connection/stream windows to 16 MiB / 4 MiB, coalesce multi-range mirror stream drains into a single `.rdb` WAL `fdatasync` via `DeferredFsyncScope`, and defer `retain_applied_wal` until after sending durable mirror ACKs.

- [#3538](https://github.com/reddb-io/reddb/pull/3538) [`420bb9b`](https://github.com/reddb-io/reddb/commit/420bb9b7023deb21a61a3f5ddc208fd44cff685c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wave 5D CPU cache-hierarchy, multi-row batch INSERT, fast-NVMe zero-timer-linger tuning, and probed Linux `io_uring` WAL acceleration: cache-line-pad (`#[repr(align(64))]`) `SnapshotManager`, `SegmentManager`, and `FastWatchdogSlot`; shard `HashIndexManager` into 16 cache-line-isolated hash shards (`ShardedHashIndex`) to cut Mixed OLTP read/write lock contention; pack `UnifiedEntity`'s hot scan header into the first 64-byte L1 line with an L2-chunked 32-byte SoA `FlatRowHeader` strip on `GrowingSegment`; add a zero-AST single-pass literal batch `INSERT` fast path (`try_fast_literal_batch_insert`) and split-phase `bulk_insert` WAL unlock; disable artificial timer linger on fast NVMe (`ewma_fsync_us < 800 µs -> 0 µs`) in `BurstLingerPredictor` so 8-thread closed-loop NVMe writers rely on zero-stall in-flight piggybacking while slow `>= 800 µs` microSD/network media keep adaptive burst coalescing; and add a zero-dependency probed Linux `io_uring` linked `WRITE + FSYNC` WAL backend with automatic `pwrite + fdatasync` fallback on restricted containers or non-Linux targets.

- [#3544](https://github.com/reddb-io/reddb/pull/3544) [`7006283`](https://github.com/reddb-io/reddb/commit/7006283163a3a504e1b62919e797e7ebb4b1ba71) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wave 5E (`M-04B` PG17 & pgRust write/mixed-OLTP/RedWire optimizations): eliminate empty result-cache write-invalidation lock storms (`vault_publication_lock` + `result_blob_promotion` + `result_blob_entries.write()`) via a Dekker `SeqCst` atomic revision/populated short-circuit; add a lock-free `min_active_xid` + `aborted_count` fast path to `SnapshotManager::try_autocommit_point_visible` and `is_idle_for_point_read`; prevent concurrent inserts from aborting unique-key fast point reads on hits, replace `inserting.lock()` + `100 µs` sleep with atomic `inserting_count` + `Condvar` wakeup, and borrow resident rows zero-copy via `SegmentManager::get_with` on backed tables; eliminate per-row `HashMap` / `String` / `Vec` heap allocations in `StorageValueWriter` (16-slot / 160 B stack-inline vocabulary) and reuse a thread-local scratch buffer in `metadata_codec`; fix `AutoTuningPlan::group_commit_window_us` propagation (`window_us_override`) so fast NVMe gets true `Duration::ZERO`, and add a dedicated `next_leader_cond` single-leader handoff baton in `StoreCommitCoordinator`; and streamline RedWire with a pre-authorized session command bitmask, zero-alloc inline `OperationContext`, no-`block_in_place` fast point `SELECT`s, a single-task direct socket fast loop with lossless pipelined upgrade to multiplexed mode, and narrowed `begin_indexed_mutation` scope in `try_execute_point_update`.

## 1.62.6

### Patch Changes

- [#3533](https://github.com/reddb-io/reddb/pull/3533) [`f7698f2`](https://github.com/reddb-io/reddb/commit/f7698f2bd8969d304a6f5675efce04132036162b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate multi-fsync replica apply stalls and Primary outbox scan/double-JSON overhead in Primary+Replica replication: enable single-fsync combined row+cursor+coalesced-relay publication on paged replicas for all plain batches (`len >= 1`, including `INSERT`/`UPDATE`/`DELETE`), encode Primary outbox rows in compact binary `RBO1` framing (`Value::Blob`, with legacy JSON compatibility), and track unretired/ready outbox batches in memory for O(1) retirement and zero-scan/zero-redecode publication.

- [#3531](https://github.com/reddb-io/reddb/pull/3531) [`7f7df31`](https://github.com/reddb-io/reddb/commit/7f7df31b6cb59883faeeb7a4df7085cb7468a16b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Overlap sharded-cluster owner local `WalDurableGrouped` `fdatasync` in parallel with outbound hot-mirror replication RPCs via a panic-safe `DeferredFsyncScope` (releasing `range_write_lock` before fsync so concurrent same-range writers coalesce into one owner fsync and one mirror RPC), and update single-row replication control/range-cursor entries in place to cut WAL and B-tree write amplification in half.

- [#3534](https://github.com/reddb-io/reddb/pull/3534) [`5f90120`](https://github.com/reddb-io/reddb/commit/5f901203ee71df1a2880813cae2509e2fc742393) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add lock-free cache-line-padded EWMA `BurstLingerPredictor` across embedded and paged WAL group commit (0 µs linger for lone writers, bounded sector/width coalescing during concurrent bursts), default single-device `AutoTuningPlan::wal_lanes` to 1 (+32% throughput / -31% disk wIO on single NVMe mounts while keeping `REDDB_WAL_LANES=2..4` opt-in), and introduce opt-in Redis-style bounded delayed durability (`ASYNC_WINDOW(ms)` / `everysec`) with explicit ring backpressure via `RedDBOptions`, `REDDB_DURABILITY`, live `SET CONFIG durability.mode`, and per-collection `CREATE TABLE ... WITH (durability = 'async_window(ms)')`.

## 1.62.5

### Patch Changes

- [#3527](https://github.com/reddb-io/reddb/pull/3527) [`2220729`](https://github.com/reddb-io/reddb/commit/222072964cf30de0261bc909e17d9b22a8a6d9e8) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Wire `AutoTuningPlan` into HTTP/execution admission defaults (fixing B-30 `execution_queue_full` on 4-core nodes), align default managed-cluster timing constants across all `FailoverProfile` presets (fixing B-31 out-of-the-box K3s cluster startup), wire `SnapshotApplyGate` concurrency to `AutoTuningPlan::snapshot_apply_concurrency`, and 64-byte cache-line-pad `SingleFlightReadCoalescer` shards and atomic counters to prevent false sharing.

## 1.62.4

### Patch Changes

- [#3520](https://github.com/reddb-io/reddb/pull/3520) [`1d318ae`](https://github.com/reddb-io/reddb/commit/1d318ae444d78ec142b69238f4db66c591bff921) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix RedWire inline `block_in_place` Tokio I/O starvation in cluster and primary-replication modes (`B-29`) while keeping standalone and read-replica paths inline, and deduplicate `/metrics` resource telemetry onto `HardwareEnvelope` / `AutoTuningPlan`.

- [#3519](https://github.com/reddb-io/reddb/pull/3519) [`0036846`](https://github.com/reddb-io/reddb/commit/0036846078b26efeec95c32f95d388ed2cb97173) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Amortize outbox-backed primary logical WAL projection barriers (eliminating per-commit dual projection `fdatasync`s and OS thread spawns while preserving strict outbox-backed crash durability) and expose live CPU/RAM/I/O resource saturation and projection efficiency metrics on `GET /metrics`.

- [#3516](https://github.com/reddb-io/reddb/pull/3516) [`d389dad`](https://github.com/reddb-io/reddb/commit/d389dad5dc45aa945cbf49a391422d0ad3e42912) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Use split-phase `WalDurableGrouped` commit for primary logical replication outboxes, skip JSON-decoding already-published outbox rows in `recover_transactional_replication`, avoid redundant synchronous outbox-retirement fsyncs on steady-state primary writes, and cap the WAL-backed coalesced replica relay tail to `24` records / `24 KiB` to cut replica embedded-WAL write amplification.

## 1.62.3

### Patch Changes

- [#3514](https://github.com/reddb-io/reddb/pull/3514) [`3740470`](https://github.com/reddb-io/reddb/commit/3740470e6d5a48cab0bfecd23aef8c1c79128215) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate per-chunk replica relay segment file creation/rename/dir-fsync stalls by combining multi-record replica apply + cursor + coalesced WAL-backed relay tail into a single embedded WAL `fdatasync` (sealing files every 256 records / 256 KiB / idle / validation), release `vault_publication_lock` during primary non-DDL logical WAL flushes so concurrent writers coalesce outbox flushes automatically, batch outbox retirement deletes, and switch `LogicalWalSpool` to `sync_data()`.

## 1.62.2

### Patch Changes

- [#3507](https://github.com/reddb-io/reddb/pull/3507) [`5d44bc8`](https://github.com/reddb-io/reddb/commit/5d44bc8fb542e98ccee727ccbe14862cce2249f7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix cluster-mode distributed Tier B SQL approximate aggregates (`APPROX_COUNT_DISTINCT`, `APPROX_PERCENTILE`, `APPROX_TOP_K`, `HLL_STATE`/`HLL_MERGE`, `TDIGEST_STATE`/`TDIGEST_MERGE`), replicate `CREATE TABLE` (with primary key index & schema) and `CREATE INDEX` DDL to read replicas, enable `TCP_NODELAY` and batched WAL apply on the primary-replica stream while avoiding per-write audit ledger writes on normal `ack_n` commits, and expose HTTP/execution-worker limit flags on `red replica`.

- [#3509](https://github.com/reddb-io/reddb/pull/3509) [`a2a8786`](https://github.com/reddb-io/reddb/commit/a2a878699e175301fa02226aea5795dc203a7c0d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add linearizable double-buffered single-flight read coalescing for hot-key cluster reads (`B-24`) and race read-only forwarded/scatter RPCs against catalog reassignment to eliminate multi-second failover stalls and post-reassignment retry sleeps.

## 1.62.1

## 1.62.0

### Minor Changes

- [#3492](https://github.com/reddb-io/reddb/pull/3492) [`c9e7919`](https://github.com/reddb-io/reddb/commit/c9e7919afe43af40e4f051aafc5bbca28aadaa1d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Implement ADR 0087 Phase 3A: add typed collection profile/strategy enums (`TableProfile`, `KvProfile`, `GraphProfile`, `TimeSeriesProfile`, `VectorIndexStrategy`) and `CollectionModel::Stream`, move `blockchain` (`TableProfile::Ledger`) and `vector.turbo` (`VectorIndexStrategy::Turbo`) out of hidden `red.config` markers onto `CollectionContract` (with read-only legacy fallback), and expose trailing `profile` and `traits` columns in `red.collections` and catalog JSON.

- [#3491](https://github.com/reddb-io/reddb/pull/3491) [`5533d51`](https://github.com/reddb-io/reddb/commit/5533d514b2b4d88ae856f6b25b6f2f6555678450) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Record ADR 0087 (Canonical Collection Taxonomy & Contract v2) and retire the legacy `CollectionModel::Mixed` variant across the engine, catalog, planner, authz, and VCS layers (failing closed on legacy `"mixed"` contracts). Also fix a VCS probabilistic entity filter collision with replicated `prob_kind` state rows.

- [#3494](https://github.com/reddb-io/reddb/pull/3494) [`9bfe36f`](https://github.com/reddb-io/reddb/commit/9bfe36ffa5767f62c6fa9cd1a2a17d1aa29a4290) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Collapse `CollectionModel` into the canonical 8-variant nested `Model(Profile)` ADT (`Table(TableProfile)`, `Document`, `Kv(KvProfile)`, `Graph(GraphProfile)`, `Vector`, `TimeSeries(TimeSeriesProfile)`, `Queue`, `Stream`), remove the redundant `table_profile` field from `CollectionContract`, persist canonical `(model, profile)` pairs with backward-compatible legacy decode, and emit canonical `model` + `profile` from `red.collections` and catalog JSON per ADR 0087.

- [#3493](https://github.com/reddb-io/reddb/pull/3493) [`5338b21`](https://github.com/reddb-io/reddb/commit/5338b21bb852986a971a97deb0c13f918eba3fac) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Move standalone probabilistic sketches (`HLL`, `CountMinSketch`, `CuckooFilter`) out of `CollectionModel` and `red.collections` into a dedicated `red.sketches` virtual view backed by a single range-sharded replicated system collection (`red.sketches.state`) per ADR 0087.

- [#3496](https://github.com/reddb-io/reddb/pull/3496) [`3f9d551`](https://github.com/reddb-io/reddb/commit/3f9d551468e777b5c50f305c3e75a78d71b99b64) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add Tier B SQL statistical analytics (ADR 0087): bounded-memory approximate aggregates (`APPROX_COUNT_DISTINCT`, `APPROX_PERCENTILE`, `APPROX_TOP_K`) and composable mergeable sketch rollup functions (`HLL_STATE`, `HLL_MERGE`, `HLL_COUNT`, `TDIGEST_STATE`, `TDIGEST_MERGE`, `TDIGEST_QUANTILE`) for Continuous Aggregates across server, embedded, and WASM execution paths.

- [#3495](https://github.com/reddb-io/reddb/pull/3495) [`8deb463`](https://github.com/reddb-io/reddb/commit/8deb463c6da2d8d72184632bfeb76b050e469c67) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Enforce ADR 0087 universal TTL & retention semantics across collection models: forbid per-row TTL and retention policies on `Table(TableProfile::Ledger)` collections, cascade incident `GraphEdge` deletion on `GraphNode` TTL expiry, execute O(1) hypertable chunk drops and ordered-id `Stream` retention sweeps, and restrict TTL/retention sweeps to the active Range Owner in cluster mode.

### Patch Changes

- [#3497](https://github.com/reddb-io/reddb/pull/3497) [`121a58b`](https://github.com/reddb-io/reddb/commit/121a58b296cac810369dee715415cf26bc509b52) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Align user documentation (`collection-models.html`, `overview.md`, `probabilistic.md`, `cache.md`), RQL knowledge reference, and generated `docs/legacy/llms.txt` with the canonical 4-layer architecture (ADR 0087).

## 1.61.15

### Patch Changes

- [#3489](https://github.com/reddb-io/reddb/pull/3489) [`b3a3108`](https://github.com/reddb-io/reddb/commit/b3a310875ad8f655c75f4a3fe5995571264482b2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Persist HLL, Sketch, and Filter state strictly in their own collections with monotonic `prob_version` ordering instead of writing probabilistic blobs into `red.config`, skip node-local probabilistic WAL writes and orphan DDL rows in cluster mode, and retain read-only fallback for legacy `red.config` entries.

## 1.61.14

### Patch Changes

- [#3487](https://github.com/reddb-io/reddb/pull/3487) [`ca1aee0`](https://github.com/reddb-io/reddb/commit/ca1aee049ac2ad4217d153a5ff5ce4aafc9d8cf9) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve cluster-replicated HLL/Sketch/Filter collection state across restarts and avoid mutating replicated probabilistic collections during local checkpoints, and enable `TCP_NODELAY` on unified service-router, gRPC server, and Rust client sockets.

## 1.61.13

### Patch Changes

- [#3483](https://github.com/reddb-io/reddb/pull/3483) [`0378d28`](https://github.com/reddb-io/reddb/commit/0378d2828b2f6cd272b70e0e3d8ccd42b0484f9a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Bound WAL recovery resident memory under `resident_memory_bytes_max` via incremental mid-replay micro-checkpoints and segment eviction without truncating the WAL until replay completes, and eliminate redundant per-row entity clones during WAL replay and paged loading.

- [#3485](https://github.com/reddb-io/reddb/pull/3485) [`a1682a4`](https://github.com/reddb-io/reddb/commit/a1682a453459fb6828fa4f36ff712d9ee9dd945e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Generalize cluster WAL-delta recovery (`try_range_position`, `try_range_wal`, and `mirror_digest`) across all 6 `EntityKind` variants (SQL Table, Hypertable, Document, KV, Config, Probabilistic, TimeSeries, Vector, Graph, and Queue) plus exact-authority `UPDATE`/`DELETE` resume, add per-range fair-share `RecoveryWal` retention (`16,384` batches / `64 MiB`), eliminate O(N\*S) TimeSeries series-dictionary and tag-index scans during snapshot capture and replica batch apply (`load_timeseries_series_tags_map` + `TimeseriesBatchInterner`), fix paged-base MVCC supersession during replicated updates, and stream snapshot batches lazily without sender-side double buffering.

- [#3484](https://github.com/reddb-io/reddb/pull/3484) [`33f2b73`](https://github.com/reddb-io/reddb/commit/33f2b73a28642928a6a935ecc04a694832f7be44) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Enable `TCP_NODELAY` on accepted HTTP/HTTPS edge sockets in `axum_edge` to eliminate the 40 ms Linux Nagle/delayed-ACK tail latency floor, cache `FileControlPlaneLog` in memory with O(1) metadata/delta queries while preserving atomic fsync writes, and switch supervisor Raft heartbeats to wire-compatible per-peer O(1) delta/empty replication with automatic full-log resync and legacy-follower fallback.

## 1.61.12

### Patch Changes

- [#3480](https://github.com/reddb-io/reddb/pull/3480) [`252774e`](https://github.com/reddb-io/reddb/commit/252774ec2cbf0f7216c168fd4d72532e99f7485a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Replace the global pager file mutex on cold page reads with `RwLock<F>` and lock-free positional disk I/O (`pread` on Unix via `FileExt::read_exact_at`, `seek_read` loop on Windows via `FileExt::seek_read`) through an optional `VfsFile::read_exact_at` path, falling back seamlessly to exclusive `seek` + `read_exact` for non-positional/WASM/in-memory backends.

- [#3479](https://github.com/reddb-io/reddb/pull/3479) [`3cf1ad8`](https://github.com/reddb-io/reddb/commit/3cf1ad8e8cec6b722dac8f35ddc50c42a990629e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up shard routing and HTTP parameterized query execution with O(log R_coll) binary-search routing in `ShardOwnershipCatalog` and `reddb-client`'s `RoutingCache`, plus a shared bounded DDL-epoch-invalidated prepared AST cache on HTTP `/query`.

- [#3481](https://github.com/reddb-io/reddb/pull/3481) [`128226a`](https://github.com/reddb-io/reddb/commit/128226aa3a1e8f550ffd89a456c9d9a184ec6618) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate global `vault_publication_lock` write stalls during checkpoints via non-blocking two-phase checkpoint preparation: stage all large dirty collections plus their key, count, and secondary indexes off-lock with streaming memory bounds, and apply only the bounded post-cutoff delta under the final publication lock instead of invalidating on concurrent writes.

## 1.61.11

### Patch Changes

- [#3477](https://github.com/reddb-io/reddb/pull/3477) [`33bd203`](https://github.com/reddb-io/reddb/commit/33bd203326c845966d690b065fba451b1e4edee3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate self-healing mirror backfill livelock under continuous live writes by shipping contiguous local WAL deltas `(snapshot_lsn..=cur_lsn]` atomically onto the target's ordered FIFO shipper channel before joint-write cutover (`replace_hot_mirror`).

## 1.61.10

### Patch Changes

- [#3475](https://github.com/reddb-io/reddb/pull/3475) [`76be98b`](https://github.com/reddb-io/reddb/commit/76be98b28037b096d4741e8117e3854e6344fad7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Prevent cluster-prefixed `EntityId`s from higher-tagged peers (`tag << 48 | seq`) from overwriting a lower-tagged node's 48-bit sequence counter during boot/WAL recovery and manifest restore, eliminating post-restart `Segment(AlreadyExists(EntityId))` collisions.

## 1.61.9

### Patch Changes

- [#3473](https://github.com/reddb-io/reddb/pull/3473) [`addc2a0`](https://github.com/reddb-io/reddb/commit/addc2a041274be1d866b2d0450985d8003978e54) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow idempotent forwarded point and scatter reads in managed clusters to wait for owner reassignment instead of returning `HTTP 504 forward_uncertain` during node stop/failover, and gate cluster coordinator detection cleanly for WASM browser builds.

## 1.61.8

### Patch Changes

- [#3470](https://github.com/reddb-io/reddb/pull/3470) [`4dca006`](https://github.com/reddb-io/reddb/commit/4dca006bc62f2f053aa482f2aba6ac46e4ccbc6e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Replicate and route `Config`, `Queue`, `HLL`, `Sketch`, and `Filter` deterministically across Primary/Replica and sharded Cluster nodes (including read-only `QUEUE LEN`/`PEEK`/`PENDING` on replicas and prepared-statement execution), retain displaced owner bases during open dynamic-cluster RF vacancies, and bound concurrent inbound range snapshot applies.

## 1.61.7

### Patch Changes

- [#3467](https://github.com/reddb-io/reddb/pull/3467) [`40c337c`](https://github.com/reddb-io/reddb/commit/40c337c4df815339a97cb314991616ede34e2c43) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Short-circuit idempotent `CREATE TABLE IF NOT EXISTS` and `CREATE [UNIQUE] INDEX [CONCURRENTLY] IF NOT EXISTS` statements when the target table or index already exists, probing under `Catalog(IS)` instead of acquiring exclusive DDL, publication, or topology locks.

- [#3466](https://github.com/reddb-io/reddb/pull/3466) [`64ab49a`](https://github.com/reddb-io/reddb/commit/64ab49a3a5492dca7e2802995759173a954106cd) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Redistribute ranges after a displaced data member returns to a stable sharded cluster.
  Avoid persisting large one-off SQL results in the cache WAL and batch new overflow
  rows during protected incremental checkpoints.
  Keep the original quorum acknowledgement open for large sharded inserts during
  checkpoint stalls. Make vector content and dimension predicates match SELECT output.

## 1.61.6

### Patch Changes

- [#3461](https://github.com/reddb-io/reddb/pull/3461) [`e96dac7`](https://github.com/reddb-io/reddb/commit/e96dac7ff05f22bcecee25cd79da07313813fdae) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Restore the embedded WebAssembly build by checking for a live cluster coordinator only on targets that support it.

## 1.61.5

### Patch Changes

- [#3459](https://github.com/reddb-io/reddb/pull/3459) [`d8a699c`](https://github.com/reddb-io/reddb/commit/d8a699cc7eae85855461d54dc62ed584b1cbf5b5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accept unquoted `hash` column names in SQL schema and data statements, including the password table in NetBird's embedded Dex migrations. Keep HASH index and partition syntax unchanged.
  Resolve zero-argument NOW() at execution time in INSERT values, including parameterized migration records.
  Accept refresh column names and UTF-8 literal convert_to defaults on BYTEA columns without evaluating arbitrary functions.
  Handle a trailing statement terminator in PostgreSQL prepared queries while rejecting multiple commands.
  Describe direct columns of a prepared SELECT before lib/pq binds it, including queries with no matching rows.

- [#3458](https://github.com/reddb-io/reddb/pull/3458) [`112edf4`](https://github.com/reddb-io/reddb/commit/112edf41f5f3ed3a804e72aad2e9ebfd85ab3a7a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up eligible COUNT and SUM queries over signed integer columns on standalone paged databases. Explicit checkpoints can now build selective columnar projections for ordinary SQL tables and reuse unchanged groups. Queries fall back to row execution when the projection cannot safely serve the current snapshot.

## 1.61.4

### Patch Changes

- [#3455](https://github.com/reddb-io/reddb/pull/3455) [`040a5a6`](https://github.com/reddb-io/reddb/commit/040a5a612e5ed2710438fb8289091098354b4aed) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Replan a managed cluster query when a cached connection to the old owner fails before the transport takes a single request frame. A pending body, an emitted frame or a reply timeout still leaves the outcome uncertain.

- [#3455](https://github.com/reddb-io/reddb/pull/3455) [`040a5a6`](https://github.com/reddb-io/reddb/commit/040a5a612e5ed2710438fb8289091098354b4aed) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Check large paged SQL replicas one record at a time during background repair. Reuse verified row hashes across ranges without retaining the payloads. Keep cold scans out of elections and use a separate time budget for bulk verification.

## 1.61.3

### Patch Changes

- [#3453](https://github.com/reddb-io/reddb/pull/3453) [`0dda5d9`](https://github.com/reddb-io/reddb/commit/0dda5d9a2b2acc4a3aa469331a86afe5d5219411) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Resume a repeated prefix of a partially installed range without deleting and reapplying verified chunks. The receiver checks the sender, term, epoch, slot bounds, watermark and ordered content. An interrupted installation remains fenced across restart. Bulk copies have separate time budgets from writes and elections.

  When the owner advances during a full snapshot, an unassigned destination can prove its completed base and replay a retained suffix in the same term and epoch. The owner still has to publish the new replica before it can serve.

  Cluster checkpoint scheduling now considers the 256 MiB WAL threshold even when only a few row IDs have changed. Disk use can exceed this threshold while the checkpoint runs.

  HTTP cluster joins with automatic rebalancing acknowledge membership after quorum commit and schedule schema transfer and rebalancing in the background. Check the returned join_status and rebalance_status and monitor local range positions before treating the member as caught up.

- [#3452](https://github.com/reddb-io/reddb/pull/3452) [`170d4f7`](https://github.com/reddb-io/reddb/commit/170d4f7b43042f00c68044476ef0abd5ec5f4461) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Prioritize repairs needed by waiting writes after a cluster election. Independent mirror proposals can reach the leader concurrently. In a degraded cluster, background copies briefly yield while a blocked batch resumes. Quorum, WAL verification and ownership checks are unchanged.

  Start a repair pass when the set of live data members changes. Wake blocked batches on catalog publication so they can recheck the routing plan and required mirrors promptly.

  Retain work from simultaneous range checks when the collection, backing store, schema, segment revisions and row slots still match. During an election, prepare hashes for a completed copy that still awaits admission. It remains ineligible to serve data or take ownership.

- [#3453](https://github.com/reddb-io/reddb/pull/3453) [`0dda5d9`](https://github.com/reddb-io/reddb/commit/0dda5d9a2b2acc4a3aa469331a86afe5d5219411) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Begin restoring up to two independent mirrors while the cluster publishes a change of ownership. Only a live owner with a blocked batch and a single eligible replacement can use this path. Snapshot fencing, WAL verification, joint writes and quorum checks still apply.

  Prioritize waiting batches when preparing range hashes. A bounded table can prepare a range at first contact when its WAL tip is still available. Reuse the validated suffix during recovery and verify the reissued WAL independently.

- [#3453](https://github.com/reddb-io/reddb/pull/3453) [`0dda5d9`](https://github.com/reddb-io/reddb/commit/0dda5d9a2b2acc4a3aa469331a86afe5d5219411) Thanks [@filipeforattini](https://github.com/filipeforattini)! - In a managed sharded cluster, check the candidate's durable control log during pre-votes and votes. A data watermark alone cannot prove that the node has the latest range assignments. Reject heartbeats that fall behind the committed catalog or conflict with it.

  The elected coordinator confirms a current-term entry with a quorum and applies the inherited catalog before granting a lease. Late heartbeat replies from another term cannot renew the lease.

  The log position travels in gRPC metadata. A patched voter with a nonempty control log cannot vote for a legacy candidate that omits this position. Upgrade all control voters before relying on the protection. Mixed versions can delay elections. Primary/Replica elections are unchanged.

  HTTP topology now reports each range's local applied LSN as a decimal string. An unavailable or incomplete copy reports null. Matching placement alone does not imply the replica has caught up.

## 1.61.2

### Patch Changes

- [#3449](https://github.com/reddb-io/reddb/pull/3449) [`edac0fa`](https://github.com/reddb-io/reddb/commit/edac0fa91239ae7c8d738cde113af6907988f77b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Protect a newly installed replica from delayed cleanup while its membership is still being published. Before dispatching a batch, the coordinator now checks the mirrors required for quorum on ranges it owns. Write readiness also excludes read-only replicas.

  Restarted mirrors can resume from a durable position when the owner can match the complete last record and supply an uninterrupted WAL history in the same term and ownership epoch. Other cases fall back to content verification or a full snapshot. The cursor accepts older positions without a hash. `ClusterRangeWalRequest` and `ClusterRangeWalReply` gain optional fields.

  Route native writes and projected reads consistently across replicas, including KV keys and graph nodes. Keep time series tags and filtered counts consistent across concurrent writes, replication and restart. These fixes do not reconstruct missing historical data. Older servers may need to verify a mirror again after a downgrade. `RangeWatermark.pending_write` is additive.

  Pause native time series writes during a rolling cluster upgrade until all nodes send inline tags. A new replica rejects an old sender's node-local series IDs to avoid assigning a different host's tags. For files with potentially incomplete tag indexes, filtered reads check the series dictionary. This may cost more on collections with many distinct series.

  After a cluster election, let blocked writes use up to four repair slots and release the placement lock once the committed catalog is applied locally. Identity probes no longer wait for WAL publication. Quorum, lease and range validation requirements are unchanged.

- [#3433](https://github.com/reddb-io/reddb/pull/3433) [`5aaed62`](https://github.com/reddb-io/reddb/commit/5aaed62010081a0a4fc70e5866d6e04584c190df) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Use upstream Tonic for gRPC with the existing compression formats. Rust integrations that imported types from `reddb-io-tonic` should use `reddb_grpc_proto::tonic` to match the generated client and server. Share hexadecimal, Base64 and decimal formatting across RedDB and count Unicode characters in CLI suggestions.

  The Rust JSON API preserves wide integers and stops clamping large numbers to integer limits. Typed integer decoding rejects fractional and out-of-range values. Escape control characters in JSON strings and keys before sending them. The parser now rejects raw U+0000 through U+001F.

  JSON inputs with repeated keys are rejected after escape decoding. The outer time-series tag map and inline RQL literals retain their existing last-write-wins behavior. Inline RQL literals normalize raw line breaks to escapes before storage. The fallible JSON writers reject non-finite numbers and malformed decimal tokens. The infallible compact and pretty formatters return JSON null for an invalid document. Scientific integers retain their exact digits. Numeric vector coordinates that overflow to infinity or underflow to zero are rejected. Typed `$bytes` query parameters require canonical padded Base64.

## 1.61.1

### Patch Changes

- [#3429](https://github.com/reddb-io/reddb/pull/3429) [`d0965ee`](https://github.com/reddb-io/reddb/commit/d0965eed8fcefd2ef205adbde7e7cfaf0a268d75) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `GET /cluster/topology` is now also served at the canonical `/v1/cluster/topology` path. The existing path keeps working. Storage formats and wire protocols are unchanged.

- [#3432](https://github.com/reddb-io/reddb/pull/3432) [`0ec04be`](https://github.com/reddb-io/reddb/commit/0ec04be03f47da7a38ab74d30a1450da20e839d3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Cluster hot mirrors now record the applied position of each range in the same WAL group as the batch that reached it, in the new system collection `red.cluster.range_cursor`. Nothing reads the position to make a decision yet. Wire protocols are unchanged.

- [#3430](https://github.com/reddb-io/reddb/pull/3430) [`5431996`](https://github.com/reddb-io/reddb/commit/5431996f084760cb8e836f14be1914d34ef4f2b5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A restarted cluster hot mirror can resume from the owner's logical WAL again. The content check compared a row without metadata against the same row with an empty metadata map and always failed, so every resume fell back to a full range snapshot. Storage formats and wire protocols are unchanged.

## 1.61.0

### Minor Changes

- [#3425](https://github.com/reddb-io/reddb/pull/3425) [`5262f61`](https://github.com/reddb-io/reddb/commit/5262f61ddf07cb248fbf5302369c5733f53e8cce) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Buffered HTTP and HTTPS requests now share a bounded worker pool and wait in the same execution queue as other server protocols. Workers take requests directly when available, preserving the reserved slot for latency-sensitive operations. Enable `reddb::http::query=trace` to inspect query timing without logging SQL text in these events. Under heavy cache traffic, short SQL queries can see higher p99 latency. Storage formats and wire protocols are unchanged.

## 1.60.6

### Patch Changes

- [#3421](https://github.com/reddb-io/reddb/pull/3421) [`1272234`](https://github.com/reddb-io/reddb/commit/1272234b9489deef6220298d39ee06796393101e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep new C ABI and embedded Python databases self-contained after close. These drivers can still open databases created with disk paging. The engine default for new standalone local stores remains automatic paging.

## 1.60.5

### Patch Changes

- [#3417](https://github.com/reddb-io/reddb/pull/3417) [`9b786be`](https://github.com/reddb-io/reddb/commit/9b786be524dfe18c8b5781ceb8431e45908e04a6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - New standalone local databases use bounded disk paging by default. Keep the WAL support directory with the database. Existing snapshots and unprepared native files retain their previous format. The runtime adjusts cache targets and checkpoint work as memory pressure changes. Inspect the active mode and working set percentage in `red.stats`.

- [#3414](https://github.com/reddb-io/reddb/pull/3414) [`440c15e`](https://github.com/reddb-io/reddb/commit/440c15e6d725aaa0c89e009568b3d685bb365050) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce full snapshot rewrites during wide autocommits in native single-file databases. The WAL can reserve up to 16 MiB of headroom when a checkpoint already covers the batch. This can increase the amount of WAL replayed at startup. The file format and durability settings are unchanged.

- [#3395](https://github.com/reddb-io/reddb/pull/3395) [`aedc001`](https://github.com/reddb-io/reddb/commit/aedc001cee8378ce0fb4244a38557f5d9615a39c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep interrupted range snapshots fenced across restarts. Withhold promotion and backfill from incomplete cluster mirrors, route reads to healthy owners, and return a retryable error for unavailable local reads during recovery.

  Preserve explicit `ON CONFLICT (shard_key) DO NOTHING` on literal multi-range inserts. In managed clusters, check owners before dispatch and retry transient failures of these keyed fragments within the admission budget. Reconfirm existing rows with the requested mirror policy. A retry can fill a partial batch and will leave existing values intact. Ordinary inserts can still have an unknown outcome if a connection fails after dispatch.

- [#3416](https://github.com/reddb-io/reddb/pull/3416) [`6c3b14a`](https://github.com/reddb-io/reddb/commit/6c3b14ad987071a7b9538a39f7e5e96c6019672a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep unfinished checkpoint metadata out of allocator updates. On reopen, recover stale native summaries only when the internal metadata reproduces the published checksums. Read-only opens leave the file unchanged.

## 1.60.4

### Patch Changes

- [#3394](https://github.com/reddb-io/reddb/pull/3394) [`1a0c39d`](https://github.com/reddb-io/reddb/commit/1a0c39d3d90e898966808bbc99ea9bb0bbc0730b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce allocations when serving HTTP Blob Cache GET hits and skip L2 promotions that would exceed the entire L1 or namespace budget.

## 1.60.3

### Patch Changes

- [#3097](https://github.com/reddb-io/reddb/pull/3097) [`c15542e`](https://github.com/reddb-io/reddb/commit/c15542e01fd097b62061365588f61ee9bb2a436b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow concurrent internal Blob Cache L2 reads, avoid redundant payload copies, and prevent in-flight reads from promoting an invalidated or replaced value.

- [#3025](https://github.com/reddb-io/reddb/pull/3025) [`5466de3`](https://github.com/reddb-io/reddb/commit/5466de3ce5e277bb69202885d8379a95af200940) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Large GROUP BY queries merge spilled aggregate states one hash partition at a time, reducing peak memory during consolidation.

## 1.60.2

### Patch Changes

- [#3390](https://github.com/reddb-io/reddb/pull/3390) [`4afe501`](https://github.com/reddb-io/reddb/commit/4afe5015be298408157471a1c60d28de07e0633c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Let a recovering cluster mirror wait for its snapshot or missing log entries within the existing write timeout. Recheck the range authority before acknowledging a waiting write so a snapshot from a different epoch cannot confirm it.

## 1.60.1

### Patch Changes

- [#3388](https://github.com/reddb-io/reddb/pull/3388) [`f5cbbd7`](https://github.com/reddb-io/reddb/commit/f5cbbd76caafb6747b1f0a4f384d6b004a6e6d6b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep WAL growth on the published file after checkpoint rotation and protect recovery against interrupted resets. Bound cluster snapshot requests by size, reject incomplete transfers and enforce the requested write quorum when mirrors are missing. Keep time-series fields intact when bootstrapping replicas of a new paged primary. Preserve replica errors and acknowledge only records that were applied. Retry distributed reads on conflicting range ownership and return a temporary error if the nodes cannot agree. Keep cluster heartbeats responsive during data publication.

## 1.60.0

### Minor Changes

- [#3386](https://github.com/reddb-io/reddb/pull/3386) [`3390419`](https://github.com/reddb-io/reddb/commit/33904197b74769546f3c298f3ad709372b8dd635) Thanks [@filipeforattini](https://github.com/filipeforattini)! - PostgreSQL connections can create private temporary tables with declared columns or populate them from a scalar or single-table SELECT. Temporary tables are scoped to one connection. Explicit transactions and queries mixing temporary and persistent tables remain unsupported.

  RQL can join vector search results to graph matches. Paged graph reads now see checkpointed nodes. Signed integer assignments and casts accept surrounding whitespace, and a failed PostgreSQL Bind clears the previous unnamed portal.

  Short primary-key UPDATE ranges can use paged hash postings. RedDB also compresses eligible small vector rows, reports checkpoint phase timings, and persists singleton replica relay data with the replay cursor. Standalone databases check legacy UUID uniqueness on open and protect tables with conflicting keys from writes.

## 1.59.1

### Patch Changes

- [#3384](https://github.com/reddb-io/reddb/pull/3384) [`66bfef8`](https://github.com/reddb-io/reddb/commit/66bfef83985c5a77d5b05cf1226b8ecbd5f81859) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep the native HTTP and gRPC connection wrapper out of WebAssembly builds so RedDB Browser compiles without Tokio TCP sockets.

## 1.59.0

### Minor Changes

- [#3382](https://github.com/reddb-io/reddb/pull/3382) [`a956b93`](https://github.com/reddb-io/reddb/commit/a956b930d9e9a89ed2c026ef22ef032ed10dbbef) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add paired release benchmarks for CPU time, peak memory, storage and indexed HTTP query latency. Consolidate the built-in SQL function catalog while preserving all 141 signatures and their resolution order.

### Patch Changes

- [#3370](https://github.com/reddb-io/reddb/pull/3370) [`fc73aa8`](https://github.com/reddb-io/reddb/commit/fc73aa8314fd3637fc9a2266e2a2d9227799a64d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse the query norm during cosine searches and index construction.
  Growing vector segments now copy only the vectors and metadata selected for the result.

- [#3381](https://github.com/reddb-io/reddb/pull/3381) [`515e47b`](https://github.com/reddb-io/reddb/commit/515e47b7179f39955f8f755a60c00f56a4a3ba58) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse the PostgreSQL DataRow buffer across result rows and honor binary result formats for direct SELECT projections on tables with declared columns.

  Keep PGWire text and binary parameters consistent for OID and REAL. Reject out-of-range SMALLINT and INTEGER inputs and report invalid hexadecimal BYTEA and UUID text as input errors.

  Node.js applications using the JavaScript driver `pg` 8.23.1 should keep its default text results. Its optional binary decoder can return incorrect integers.

- [#3369](https://github.com/reddb-io/reddb/pull/3369) [`bff8861`](https://github.com/reddb-io/reddb/commit/bff8861dc859289f4e1c89962cc998ae92adf403) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep direct RedWire WebSocket sessions open after the HTTPS upgrade on `/redwire`.
  Count the connection as active until the WebSocket closes.

- [#3379](https://github.com/reddb-io/reddb/pull/3379) [`cb6259e`](https://github.com/reddb-io/reddb/commit/cb6259e34ce0c1c0d2cabac7881490a5d5360261) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Borrow unescaped SQL text during lexing and avoid temporary string copies in INSERT VALUES on native and WebAssembly builds.

- [#3380](https://github.com/reddb-io/reddb/pull/3380) [`6be91ac`](https://github.com/reddb-io/reddb/commit/6be91aca2ee4360fdbeb38aac640e78fc8f00de4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse INSERT table and column buffers and reduce short-text cache collisions in native and WebAssembly builds.

- [#3371](https://github.com/reddb-io/reddb/pull/3371) [`725a220`](https://github.com/reddb-io/reddb/commit/725a220a609bb7e2698b61a780605a90cba8f5db) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Return the expected HTTP 403 when the private workspace service rejects a request on Windows.

## 1.58.0

### Minor Changes

- [#3367](https://github.com/reddb-io/reddb/pull/3367) [`d16079b`](https://github.com/reddb-io/reddb/commit/d16079b55ddea94a19d743d7776ac3260b373b81) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep hot mirrors caught up across repeated owner changes. Set REDDB_CLUSTER_FAILURE_DOMAINS consistently across members to prefer separate physical hosts during hash placement, repair and mirror rebalancing.

  Combine adjacent checkpoint writes covered by WAL reservations or before-images, preserving publication barriers and recovery checks.

  Opt in to managed sharded clusters with REDDB_CLUSTER_VOTERS. Discover configured workers with a fixed voting majority, expose membership and physical placement over HTTP, and rebalance after members stabilize.

  Inspect member health and per-node volume capacity with `GET /cluster/status?members=1` in standalone, Primary/Replica and sharded deployments. Observing topology never promotes a replica. For operator-controlled promotion in Primary/Replica deployments, leave `REDDB_SUPERVISOR_PEERS` unset.

### Patch Changes

- [#3374](https://github.com/reddb-io/reddb/pull/3374) [`919fefc`](https://github.com/reddb-io/reddb/commit/919fefc33b9df42f5c71cbc21f4b1db749454a22) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Avoid allocating a lowercase copy of each query during language detection in native and WebAssembly builds.

- [#3376](https://github.com/reddb-io/reddb/pull/3376) [`98d23ac`](https://github.com/reddb-io/reddb/commit/98d23aca31b01ebd7a3107bc7ff83098679d97e2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce allocations when parsing SQL identifiers, text literals, and multi-row INSERT statements in native and WebAssembly builds.

- [#3375](https://github.com/reddb-io/reddb/pull/3375) [`7f5e60b`](https://github.com/reddb-io/reddb/commit/7f5e60b6f60a26ad9394f1147575444563dd1331) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce memory allocations when tokenizing numbers, string literals, and identifiers in native and WebAssembly builds.

- [#3372](https://github.com/reddb-io/reddb/pull/3372) [`8525761`](https://github.com/reddb-io/reddb/commit/8525761cc95b9cb5e70ec04972e1f5b1a8035cc4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep SQL queries on the SQL path when comments or whitespace precede or separate keywords.
  Preserve WITH clauses when binding parameters on native and WebAssembly runtimes.

- [#3377](https://github.com/reddb-io/reddb/pull/3377) [`3854ec4`](https://github.com/reddb-io/reddb/commit/3854ec4210af758639d459ad1cce7481f4da7bc0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse empty INSERT row buffers across local SQL calls on native and WebAssembly builds while preserving owned query results.

## 1.57.1

## 1.57.0

### Minor Changes

- [#3360](https://github.com/reddb-io/reddb/pull/3360) [`cd4ee2b`](https://github.com/reddb-io/reddb/commit/cd4ee2b2604fe0c18a723f1a72bc92c3e84159cf) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Choose a replication factor per collection before placement, optionally compress the third active copy at RF 3, inspect disk capacity and rebalance hot mirrors after adding nodes. Upgrade all members before enabling per-collection policies.

  Cluster members now stagger incremental checkpoints for committed table rows. Publication can still pause writers. This release also improves ordered mirror delivery, replicates the current row after an upsert, and resets the peer observation window on leader election. Prometheus writes follow the range owner and repeated scrape labels take less space on disk.

### Patch Changes

- [#3361](https://github.com/reddb-io/reddb/pull/3361) [`723e533`](https://github.com/reddb-io/reddb/commit/723e533e5c4d78d394656016af2c37280ed3da3b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix table creation and reopening on bounded MCU storage. Stable RedDB releases now include a version-matched experimental Arduino Nano ESP32 firmware archive with the recovery workload, ELF and partition layout.

## 1.56.1

## 1.56.0

### Minor Changes

- **Cluster WAL Group Commit, Zero-Alloc Direct Storage Aggregations & Atomic Batched Failover (Phase I: [#3339](https://github.com/reddb-io/reddb/pull/3339)):**
  - Implemented split-phase paged & embedded WAL group commit (`enqueue_paged_actions` with `'static` `ArcRwLockReadGuard` + `enqueue_deferred_store_wal_actions`) releasing `row_constraint_lock`, `topology_guard`, and `vault_publication_lock` before awaiting `fsync` on both single-row `PRIMARY KEY` `INSERT`s and RF=3 hot-mirror `apply_fenced_batch` streams, plus fixed a monotonic counter-leak bug in `StoreCommitCoordinator::run_group_commit_loop` under sustained overlapping bursts — lifting `W3a` (`120x50` QUORUM) by `+69%` (`19,613 rows/s`, `p99 = 18.6 ms`), `W3b` (`120x200` QUORUM) by `+50%` (`39,760 rows/s`, `p99 = 47.2 ms`), `W7` 2D Hypertable (`30k` pts QUORUM) by `+44%` (`44,699 pts/s`, `p99 = 40.5 ms`), and `W1` single-row `12w` QUORUM by `+24%` (`1,990 ops/s`, `p99 = 17.7 ms`) while preserving 100% WAL `fsync` durability.
  - Replaced full SQL `QueryRecord` materialization in distributed partial aggregations and scatter-gather `COUNT(*)` (`LiveClusterCoordinator`) with direct MVCC `scan_for_each_zoned_with_stats` + `ZoneColPred` pushdown, L1-cached `OwnedHashFilter` slot spans, stack integer formatting, schema-pointer slot caching, low-cardinality text memoization, and concurrent remote-first scatter dispatch — slashing 1h window multi-agg `p50` by `6.62x` (`90.4 ms -> 13.65 ms`, `p95 = 14.44 ms`), `GROUP BY host` Top-10 `p50` by `7.36x` (`104.4 ms -> 14.19 ms`, `p95 = 15.37 ms`), and `W4` scatter-gather `COUNT(*)` / secondary filters by `3.0x-5.0x` (`14.08 ms` / `10.18 ms`).
  - Added atomic batched failover (`ClusterCatalogEvent::FailoverRanges` + `apply_range_updates_batch` + immediate `broadcast_heartbeat_once`) and bounded failover retry with surviving-seed-first topology refresh and 400 ms connect timeout to `ClusterHttpClient` and `ClusterRedWireClient` (never retrying SQL syntax, PK/UNIQUE, auth, or 400/404 errors) — cutting catalog failover latency by `-36%` (`1,106 ms -> 705 ms`) and disruption window by `2.22x` (`2,101 ms -> 948 ms`) with zero committed row loss under `SIGKILL`.
- **Release Tooling Hardening ([#3340](https://github.com/reddb-io/reddb/pull/3340)):**
  - Hardened `scripts/wait-for-npm-package.sh` (36x10s default propagation window + per-attempt isolated npm cache) and `verify-published-sdk` (bounded `npm install` retry + 12m timeout) so npm CDN propagation delays no longer fail `@reddb-io/client-bun` publication or post-publish SDK verification.

## 1.55.0

### Minor Changes

- **Live Multi-Writer Sharded Cluster (`LiveClusterCoordinator`) & Raft-Equivalent Supervisor Quorum ([#3329](https://github.com/reddb-io/reddb/pull/3329), [#3330](https://github.com/reddb-io/reddb/pull/3330), [#3331](https://github.com/reddb-io/reddb/pull/3331), [#3332](https://github.com/reddb-io/reddb/pull/3332), [#3333](https://github.com/reddb-io/reddb/pull/3333)):**
  - Shipped live multi-writer cluster sharding across 16,384 BLAKE3 hash slots (`ShardOwnershipCatalog`) with 16-bit node-prefixed `EntityId` collision isolation, durable `FileControlPlaneLog` / `FileTermStore` / `FileLastVoteStore` / `FileWatermarkStore` consensus, standalone Witness voting nodes (`--role witness`), hot in-process failover (`SwapDb`), and automatic per-range hot-mirror failover with `(range_id, term, ownership_epoch)` fencing.
  - Added any-node routing (`ForwardQuery`, `ForwardBulkInsert`), typed `MOVED` redirects (`HTTP 421` + `X-RedDB-Moved` / RedWire `0x31`), smart topology-aware `ClusterHttpClient` and `ClusterRedWireClient`, zero-double-parse prepared statement routing, coalesced `QUORUM` mirror shippers, and transactional `apply_fenced_batch`.
  - Added distributed 2D Space×Time Hypertable sharding (`CREATE HYPERTABLE ... TIME_COLUMN ts CHUNK_INTERVAL '...' PARTITION BY HASH (space_col)`) with synchronized chunk metadata across owners and hot mirrors plus local event-time chunk pruning.
- **Compact Binary+Zstd Mirror Codec, Elastic Scaling, Self-Healing & Distributed Metrics Aggregations (Phase F: [#3334](https://github.com/reddb-io/reddb/pull/3334), [#3336](https://github.com/reddb-io/reddb/pull/3336)):**
  - Replaced JSON replication wire records with compact binary + opportunistic zstd (`RDCB` v1) framing (`crates/reddb-wire/src/replication/change_record.rs`).
  - Added one-call elastic cluster join (`POST /cluster/join`, `auto_rebalance` enabled by default for data nodes), online `POST /cluster/split` & `POST /cluster/rebalance` via fenced binary `BackfillRange` snapshots (`716 ms` 3→4 auto-scale), async eviction of unowned range rows, and automatic RF=3 self-healing + crash-rejoin catch-up in `reconcile_cluster_health` (with active-mirror checkpoint stall grace preventing false snapshot storms during `.rdb` checkpoints).
  - Implemented bounded scatter-gather reads with two-phase partial-state distributed aggregations (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `GROUP BY`, `ORDER BY`, `OFFSET`, `LIMIT`) and zero RF=3 mirror double-counting.
- **Cold-Tier Reed-Solomon `k+m` Erasure Coding & Isolated Physical Range Backup/Restore (Phase G: [#3335](https://github.com/reddb-io/reddb/pull/3335)):**
  - Added pure-Rust `GF(2^8)` systematic Cauchy Reed-Solomon erasure coding (`crates/reddb-server/src/cluster/erasure.rs`) with `RDES` v1 per-shard CRC32 integrity verification and bit-rot self-healing, cutting cold storage amplification from `3.0x` (RF=3) to `1.5x` (`2+1` / `4+2`; `-50.0%` vs RF=3 zstd, `-93.5%` vs raw RF=3).
  - Wired live `ArchivedRangeReplica` recovery (`StoreArchiveShard`, `FetchArchiveShard`, `DeleteArchiveShard`, `ExportRangeArchive` RPCs), `POST /cluster/range/backup` (`erasure` or self-contained `RDAR` v1 `file`), and `POST /cluster/range/restore` with RPO watermark guard and isolated single-range quarantine/repair.
- **Hot-Path Mirror Apply Optimization, Automated Cold-Tiering & Auto-Split, and Rebalance Consistency Hardening (Phase H: [#3337](https://github.com/reddb-io/reddb/pull/3337)):**
  - Eliminated a hidden `O(N^2)` `table_row_versions_by_logical_id` scan on fresh replicated `INSERT`s, eliminated redundant `store.get` and duplicate `UPDATE` scans, switched `apply_fenced_batch` to lazy SHA-256 tail/duplicate hashing, hoisted batch guards/cache invalidation, and added `IndexStore::has_any_index_for_collection` zero-index fast path — reaching `30,488 rows/s` (`p99 = 68.0 ms`) on `120x200` bulk ingest and `36,520 pts/s` (`p99 = 55.6 ms`) on 30k 2D Hypertable telemetry (`3-node RF=3 QUORUM`, `57.1 MB` idle cluster RAM).
  - Added replicated `WireTieringPolicy`, `POST /cluster/tiering/policy`, `ClusterCatalogEvent::SetTieringPolicy` & `RemoveArchive`, and bounded background automation in `reconcile_cluster_health` for scheduled cold-tier Reed-Solomon sealing, archive retention rotation GC, and hot-range online auto-splitting.
  - Hardened live rebalance & scatter consistency: exact disjoint scatter-gather partition invariant (`scatter_partition_is_exact` + atomic `handle_forward_query`), authoritative owner-watermark backfill guard in `rebalance_range_online` (`rebalance_target_proven_caught_up`), uncommitted insert rollback + transparent epoch-transition retry on hot-mirror fences, and immediate `broadcast_heartbeat_once` after control-plane transitions.

## 1.54.0

### Minor Changes

- **Security — PromQL & Prometheus `remote_write` IAM enforcement ([#3325](https://github.com/reddb-io/reddb/pull/3325), closes [#3286](https://github.com/reddb-io/reddb/issues/3286)):**
  - Enforced IAM `select` policies on `/api/v1/query`, `/api/v1/query_range`, and `/prometheus/api/v1/*` aliases across `metrics:<tenant>`, `metrics:<collection>`, `table:<collection>`, and `collection:<collection>` in both `LegacyRbac` and `PolicyOnly` modes, preventing write-only cross-tenant credentials from reading any tenant (including `default`) and filtering out denied metrics collections.
  - Enforced IAM `insert` policies and write-role floor on `/api/v1/write` (`remote_write`) prior to collection metadata lookup and payload decoding.
  - Allowed `Role::Read` callers to execute read-only form `POST /api/v1/query` and `POST /api/v1/query_range` under the same IAM `select` gate.
- **Storage, WAL, `VACUUM FULL` & Bulk `DELETE` performance (Waves 2–6: [#3317](https://github.com/reddb-io/reddb/pull/3317), [#3318](https://github.com/reddb-io/reddb/pull/3318), [#3319](https://github.com/reddb-io/reddb/pull/3319), [#3320](https://github.com/reddb-io/reddb/pull/3320), [#3322](https://github.com/reddb-io/reddb/pull/3322), [#3324](https://github.com/reddb-io/reddb/pull/3324)):**
  - Added compact bulk `DELETE` WAL frames (`BulkStampXmax` tag 8 & `BulkDeleteEntityRecords` tag 9) with lossless cold-reopen replay, cutting 20k-row `DELETE` latency `12.6x` (`206.0 -> 16.4 ms`) and combined `DELETE 80% + VACUUM FULL` by `-58.5%` (`serverless`: `436.4 -> 180.9 ms`) and `-63.4%` (`embedded`: `402.5 -> 147.2 ms`), reclaiming `90.5%` of physical `.rdb` space (`284 KB`, `4.7x` smaller than PostgreSQL 18.7).
  - Eliminated redundant `fsync`s during `VACUUM FULL` and skipped internal system collections (`red.query.stats_catalog`, `red.cache.blob_l2`) in planner-stats refresh (fixing a repeat `VACUUM FULL` stats rewrite loop and cutting no-op `VACUUM FULL` `28.8x`: `296.6 -> 10.3 ms`).
  - Added write-through preallocated WAL, filesystem-aware storage profile detection (`Ext4`/`Xfs`/`Apfs`/`Ntfs`/`Nfs`/`Fat32`/etc.), single-row OLTP write fast paths, and lock-free read/write concurrency hardening (`4R+2W`).
- **Loaded RAM USS compaction & L1/L2/L3 cache density (Wave 5B: [#3323](https://github.com/reddb-io/reddb/pull/3323)):**
  - Shrank `UnifiedEntity` (`<= 144 B`), `EntityData` (`<= 40 B`), `RowData` (`<= 40 B`), `CanonicalKey` (`<= 24 B`), and `UnifiedRecord` (`<= 184 B`) via boxed cold variants and thread-local short-string interning (`<= 16 B`).
  - Added `HashIndex::Fixed8Unique`, deduplicated covering unique indexes, streaming `CREATE INDEX`, and `SortedCompositeIndex::PairScalar`, cutting loaded 25k-row USS to `29.01 MiB` (`embedded`) / `30.43 MiB` (`serverless`) with zero memory spike on bulk `DELETE` and `12.91 / 14.84 MiB` post-`VACUUM FULL`.
- **Direct Columnar PGWire `COPY ... FROM STDIN` & Protocol Hardening ([#3311](https://github.com/reddb-io/reddb/pull/3311), [#3312](https://github.com/reddb-io/reddb/pull/3312), [#3313](https://github.com/reddb-io/reddb/pull/3313), [#3314](https://github.com/reddb-io/reddb/pull/3314), [#3317](https://github.com/reddb-io/reddb/pull/3317), [#3320](https://github.com/reddb-io/reddb/pull/3320), [#3322](https://github.com/reddb-io/reddb/pull/3322), [#3324](https://github.com/reddb-io/reddb/pull/3324)):**
  - Implemented direct columnar PGWire `COPY ... FROM STDIN` with unrolled CSV/TEXT parsing, single-pass unique/PK validation, and single-frame WAL commit (`357k rows/s`, `69.9 ms` for 25k CSV+HEADER rows).
  - Fixed PGWire extended-query parameter binding, SQL `UPDATE` schema preservation, gRPC `BIGINT` encoding, mixed graph `collection` queries, WSS CLI upgrades, embedded `VACUUM FULL` physical compaction, parameterized `BETWEEN`/`IN` index lowering, and compiled fast point lookups.
- **P1/P2 Hardening & Permanent Regression Suite ([#3321](https://github.com/reddb-io/reddb/pull/3321), [#3322](https://github.com/reddb-io/reddb/pull/3322), [#3323](https://github.com/reddb-io/reddb/pull/3323), [#3324](https://github.com/reddb-io/reddb/pull/3324), [#3325](https://github.com/reddb-io/reddb/pull/3325)):**
  - Fixed document B-tree index persistence/maintenance, plan cache invalidation across DDL/rollback, `paged_hash_index` recovery (`#3137`), `COPY` CSV quote/delimiter/null edge cases, and lock-manager fast-intent vs DDL exclusivity.
  - Added `hotfix_and_wave_regressions` (`23/23`), `handlers_metrics` IAM regression suite (`6/6`), `perf_and_space_truth` (`9/9`), and cross-platform `perf_gate.py` / `perf_gate.ps1` verification preserving strict guarded DWB durability (`8.00 fsyncs/frame`).

## 1.53.1

### Patch Changes

- Enable `CARGO_PROFILE_RELEASE_LTO=thin` in the source `Dockerfile` build so the release container image stays comfortably below the 69 MiB Artifact Size Gate while preserving `opt-level = 3` runtime throughput.
- Make `VACUUM FULL` always execute an explicit repacking pass (and a second relocation pass when interior holes open) even on clean/0-freelist legacy `.rdb` files upgraded from `<= 1.52.0`, so a single `VACUUM FULL;` compacts legacy ~50%-full B-tree leaves into dense 95%-packed dictionary leaves and truncates reclaimed tail pages in place; return exact net physical pages reclaimed.
- Add `docs/release/v1.53.1.md` documenting in-place upgrade, one-way format markers (`0xd9` BigInt varint, `RER3`, `RDZ1` ZSTD snapshots), and post-upgrade `VACUUM FULL` guidance.

## 1.53.0

### Minor Changes

- [#3308](https://github.com/reddb-io/reddb/pull/3308) [`beef4b2`](https://github.com/reddb-io/reddb/commit/beef4b2b6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Major engine performance, storage compaction, cache-residency, schema ergonomics, and crash-safe `VACUUM FULL` release:
  - **Memory & hot-path throughput:** shrank `Value` (`48B -> 32B`), `EntityData` (`120B -> 104B`), and `UnifiedEntity` (`232B -> 216B`); eliminated FP32 copies in `TurboQuant` (`-71.6%` resident RAM, `RwLock` concurrent queries); cut guarded DWB writes to `8` `fsync`s/frame; added direct `WHERE rid IN (...)` point lookup (`0` rows scanned), streaming zero-DOM query JSON, local `CredentialRegistry` auth cache, Streamable HTTP `/mcp`, and MCP VCS sandbox tools.
  - **On-disk compaction (backward-compatible):** added zigzag varint `BigInt` (`0xd9`), RER2/RER3 row compaction, ZSTD (`RDZ1`) compact snapshots (`>= 64 KiB`, shrinking embedded `.rdb` by `-70%` and snapshots by `-80%`), and B-tree rightmost-leaf append packing (`49.8% -> 95.2%` leaf occupancy, shrinking paged `.rdb` by `-43%` with `-57%` fewer leaves).
  - **L1/L2 cache-resident SQL execution:** added 128-partition radix `GROUP BY` (`2.66x` faster on 150k rows / 50k groups) and fused direct-scan L1-hot radix `HASH JOIN` (`59x` faster on 25k x 25k joins).
  - **Canonical `r*` system envelope & auto-PK unique index:** exposed `rid`, `rcollection`, `rkind`, `rtenant`, `rcreated_at`, `rupdated_at`, freeing `kind`, `collection` (including unquoted in RQL), `tenant`, `created_at`, and `updated_at` for user schemas without breaking legacy aliases; auto-created unique hash index `__pk_idx_<table>` on declared `PRIMARY KEY`s with cold-safe boot rehydration.
  - **Crash-safe `VACUUM FULL` physical `.rdb` compaction:** added `FreeList::drain_contiguous_tail`, lowest-page-ID trunk allocation order, `Pager::truncate_trailing_free_pages` (dual-superblock atomic publication before `set_len` + `fsync`), and 2-epoch CoW repacking wired to `VACUUM FULL` (`-40.2%` physical `.rdb` shrink after 85% delete with lossless cold reopen).
  - **Anti-gaming truth suite & CI perf gate:** added `perf_and_space_truth` (`truth_01..truth_09`), cross-platform `scripts/perf_gate.py`, and manual `.github/workflows/perf-gate.yml`.

### Patch Changes

- [#3307](https://github.com/reddb-io/reddb/pull/3307) [`39810aa`](https://github.com/reddb-io/reddb/commit/39810aa20) [`3d26fc7`](https://github.com/reddb-io/reddb/commit/3d26fc785) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Apply `LIMIT`/`OFFSET` pagination strictly after filtering and ordering on indexed scans, preserve signed expressions in `WHERE col BETWEEN` bounds without losing range-index literal folding, short-circuit `LIMIT 0` on hash-index lookups, and use `O(N log k)` Top-K selection with in-place offset draining.

## 1.52.0

### Minor Changes

- [#3284](https://github.com/reddb-io/reddb/pull/3284) [`7f72423`](https://github.com/reddb-io/reddb/commit/7f72423ce) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Close every way around `red.config` permissions: require admin for sensitive config namespaces across HTTP, `PUT CONFIG`, AI credentials, and model registry; treat `red.config` as a system collection redacted for non-admins and excluded from non-admin search/inline resolvers; retire legacy `red_config` migration (`reddb_storage_retired_collection_present`) and add `red recover-paged-wal --reconcile-legacy-runtime-catalogs`.

### Patch Changes

- [#3281](https://github.com/reddb-io/reddb/pull/3281) [`3afc605`](https://github.com/reddb-io/reddb/commit/3afc605f8) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Guard logins against brute force with per-principal SCRAM rate limiting (refunding successful exchanges), optional source bans (`REDDB_AUTH_BAN_SOURCE=on`) and progressive account/source delays (`429` + `Retry-After`), `/admin/auth/login-guard`, `reddb_auth_login_*` metrics, `auth.login_ban` ledger events, and live `SET CONFIG auth.login.*` / `auth.session_ttl_secs`.

- [#3285](https://github.com/reddb-io/reddb/pull/3285) [`d4d1bcf`](https://github.com/reddb-io/reddb/commit/d4d1bcff0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep writable server scratch files (`<data>.red/tmp`) and audit logs (`<data>.red/logs/audit.log`) on the data volume instead of `/tmp`, with crash cleanup, ownership validation, `REDDB_TEMP_MAX_BYTES` cap, and `RED_AUDIT_MAX_ARCHIVES` rotation pruning (`audit.archive_pruned`).

## 1.51.5

### Patch Changes

- [#3273](https://github.com/reddb-io/reddb/pull/3273) [`651edba`](https://github.com/reddb-io/reddb/commit/651edba0a3a4862f8c12698c2df311a72dfd2d34) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accept boolean COALESCE predicates in PostgreSQL queries and preserve NULL through negation. This fixes the NetBird Management query that reads proxy-targeted domain resources in its network-map snapshot.

## 1.51.4

### Patch Changes

- [#3270](https://github.com/reddb-io/reddb/pull/3270) [`80c8619`](https://github.com/reddb-io/reddb/commit/80c8619a9f09f27f96b371d35537c92cf6294e9b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Throttle password logins with per-principal and per-source token buckets that answer `429` with `Retry-After` before hashing, and cut the per-login cost of persistent session issuance by writing the credential record in one buffered write.

## 1.51.3

### Patch Changes

- [#3261](https://github.com/reddb-io/reddb/pull/3261) [`f55f991`](https://github.com/reddb-io/reddb/commit/f55f991f5bbd5268cd5c701627472ac0035fe4bd) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep B-tree interior pages within one page when deletes rebalance trees with keys of very different lengths. A delete could refresh a parent separator to a longer key, rotate a longer key through a full parent, or merge pages whose separators no longer fit, and an interior split could leave almost every long separator on one side. Each refused with "interior rebuild overflowed page" after the leaves were written, and the store fenced writes on every reopen. Rebalancing now keeps the old separator, skips a borrow or leaves a page underfull when the rewrite would not fit, and an interior split balances bytes when its count midpoint would not fit. An interior page is never left without a separator: its sibling lends an edge child and the parent splits if needed. Cursors and sorted inserts step over empty leaves left by earlier builds, and a leaf emptied under a separator-less page is removed.

- [#3267](https://github.com/reddb-io/reddb/pull/3267) [`01972f1`](https://github.com/reddb-io/reddb/commit/01972f144257e6019a54e3d4f16e8c2beb3e5d95) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Extend PostgreSQL SQL compatibility with ordered and distinct array aggregation, array containment and overlap, UNNEST WITH ORDINALITY, JSONB text-path extraction, and parameterized Unicode ILIKE. Require parity for all 91 forms in the PGWire SQL vocabulary corpus.

## 1.51.2

### Patch Changes

- [#3265](https://github.com/reddb-io/reddb/pull/3265) [`a69bf94`](https://github.com/reddb-io/reddb/commit/a69bf94a72ba2d22f42f7c78daf06646b1703241) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Return parameterized UPDATE and DELETE rows over PGWire, keep single-table wildcard results aligned with declared columns, and support bound PostgreSQL column, key, type, and relation metadata lookups.

- [#3263](https://github.com/reddb-io/reddb/pull/3263) [`c42036d`](https://github.com/reddb-io/reddb/commit/c42036d4b28cb30ad60980970379efb98759cb56) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix PGWire queries that expand JSON peer-group IDs, including NetBird network router membership, allowed users, and service access groups.

## 1.51.1

### Patch Changes

- [#3256](https://github.com/reddb-io/reddb/pull/3256) [`c1982fb`](https://github.com/reddb-io/reddb/commit/c1982fbc94171b9af8b61907f49de308efc55434) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support one-dimensional SQL array subscripts, fixed-interval DATE_BIN, and timestamp conversion with AT TIME ZONE through PGWire.

- [#3256](https://github.com/reddb-io/reddb/pull/3256) [`c1982fb`](https://github.com/reddb-io/reddb/commit/c1982fbc94171b9af8b61907f49de308efc55434) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Populate existing table rows when a column is added with a default, and publish the schema and rows together.

- [#3256](https://github.com/reddb-io/reddb/pull/3256) [`c1982fb`](https://github.com/reddb-io/reddb/commit/c1982fbc94171b9af8b61907f49de308efc55434) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Generate omitted SQL identity values from durable column-owned counters in CREATE TABLE.

- [#3250](https://github.com/reddb-io/reddb/pull/3250) [`62488a2`](https://github.com/reddb-io/reddb/commit/62488a2136ccfed51c7f20f5849ddaa1b363f4ca) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Map INSERT SELECT without a column list to the declared table columns in positional order.

- [#3256](https://github.com/reddb-io/reddb/pull/3256) [`c1982fb`](https://github.com/reddb-io/reddb/commit/c1982fbc94171b9af8b61907f49de308efc55434) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support UPDATE FROM and DELETE USING with a named source table through PGWire.

- [#3256](https://github.com/reddb-io/reddb/pull/3256) [`c1982fb`](https://github.com/reddb-io/reddb/commit/c1982fbc94171b9af8b61907f49de308efc55434) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support PostgreSQL JSON extraction operators, JSONB containment and JSONB_SET through PGWire.

- [#3256](https://github.com/reddb-io/reddb/pull/3256) [`c1982fb`](https://github.com/reddb-io/reddb/commit/c1982fbc94171b9af8b61907f49de308efc55434) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep SQL savepoints available after ROLLBACK TO so clients can roll back again or release the savepoint.

- [#3256](https://github.com/reddb-io/reddb/pull/3256) [`c1982fb`](https://github.com/reddb-io/reddb/commit/c1982fbc94171b9af8b61907f49de308efc55434) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support SQL MERGE INTO with a named source table, a matched UPDATE arm and an unmatched INSERT arm.

- [#3250](https://github.com/reddb-io/reddb/pull/3250) [`62488a2`](https://github.com/reddb-io/reddb/commit/62488a2136ccfed51c7f20f5849ddaa1b363f4ca) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve SQL NULL semantics for NOT IN filters and projections with a nullable subquery.

- [#3256](https://github.com/reddb-io/reddb/pull/3256) [`c1982fb`](https://github.com/reddb-io/reddb/commit/c1982fbc94171b9af8b61907f49de308efc55434) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support correlated scalar SELECT projections, including NetBird group membership arrays, as well as INNER JOIN USING and LEFT JOIN LATERAL ON TRUE. Preserve null extension for unmatched rows in outer joins.

- [#3250](https://github.com/reddb-io/reddb/pull/3250) [`62488a2`](https://github.com/reddb-io/reddb/commit/62488a2136ccfed51c7f20f5849ddaa1b363f4ca) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support SQL ROLLUP and CUBE for table grouping, and ARRAY_LENGTH for one-dimensional arrays over PGWire.

## 1.51.0

### Minor Changes

- [#3251](https://github.com/reddb-io/reddb/pull/3251) [`86c2d7b`](https://github.com/reddb-io/reddb/commit/86c2d7b3f3472ae81dcfcf8b7ea3c4bb2a93a3ed) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Expose native RedDB dashboard metrics for ingress connections, HTTP responses, and SQL failures. Include an authenticated Prometheus scrape contract and local pilot.

## 1.50.2

### Patch Changes

- [#3247](https://github.com/reddb-io/reddb/pull/3247) [`2032561`](https://github.com/reddb-io/reddb/commit/20325619800be4a31eb0b7a7579bbc23a7e0f125) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support one-dimensional SQL array construction and casts, CARDINALITY, and standalone UNNEST sources over PGWire.

- [#3246](https://github.com/reddb-io/reddb/pull/3246) [`805d037`](https://github.com/reddb-io/reddb/commit/805d037d60cd708cb341a8fd62c412fc359aadf0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accept PostgreSQL boolean columns as WHERE predicates, including qualified columns in NetBird's DNS joins.

- [#3247](https://github.com/reddb-io/reddb/pull/3247) [`2032561`](https://github.com/reddb-io/reddb/commit/20325619800be4a31eb0b7a7579bbc23a7e0f125) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support PostgreSQL bytewise C collation comparisons, timestamp literal truncation and epoch extraction from fixed intervals.

- [#3240](https://github.com/reddb-io/reddb/pull/3240) [`d96193e`](https://github.com/reddb-io/reddb/commit/d96193ee8b2d1dddb655e2811387ddb7260b3d02) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support PostgreSQL `NULLIF`, `GREATEST`, and `LEAST` expressions in projections and filters.

- [#3247](https://github.com/reddb-io/reddb/pull/3247) [`2032561`](https://github.com/reddb-io/reddb/commit/20325619800be4a31eb0b7a7579bbc23a7e0f125) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support ordered DISTINCT ON and explicit GROUPING SETS on SQL table queries.

- [#3247](https://github.com/reddb-io/reddb/pull/3247) [`2032561`](https://github.com/reddb-io/reddb/commit/20325619800be4a31eb0b7a7579bbc23a7e0f125) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support correlated subqueries in PostgreSQL-style `CROSS JOIN LATERAL`.

- [#3246](https://github.com/reddb-io/reddb/pull/3246) [`805d037`](https://github.com/reddb-io/reddb/commit/805d037d60cd708cb341a8fd62c412fc359aadf0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accept SELECT projection aliases without `AS` and return aliased constants from JOIN projections for NetBird DNS zone reads.

- [#3244](https://github.com/reddb-io/reddb/pull/3244) [`5db8447`](https://github.com/reddb-io/reddb/commit/5db844782836bf09faeee1efd7725644e14296ed) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support parenthesized `LIKE` predicates with bound PostgreSQL parameters in the policy lookup used when NetBird removes a peer.

- [#3240](https://github.com/reddb-io/reddb/pull/3240) [`d96193e`](https://github.com/reddb-io/reddb/commit/d96193ee8b2d1dddb655e2811387ddb7260b3d02) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accept PostgreSQL `SELECT ALL`, `LIMIT ALL`, and null pagination counts. `LIMIT` and `FETCH ... ONLY` treat null as unbounded, while `OFFSET` treats null as zero, including when supplied as a bound parameter.

- [#3244](https://github.com/reddb-io/reddb/pull/3244) [`5db8447`](https://github.com/reddb-io/reddb/commit/5db844782836bf09faeee1efd7725644e14296ed) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support PostgreSQL read-only transactions, including NetBird's repeatable-read network-map snapshots.

- [#3240](https://github.com/reddb-io/reddb/pull/3240) [`d96193e`](https://github.com/reddb-io/reddb/commit/d96193ee8b2d1dddb655e2811387ddb7260b3d02) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support PostgreSQL `= SOME($1)` for bound arrays with the same semantics as `= ANY($1)`.

- [#3247](https://github.com/reddb-io/reddb/pull/3247) [`2032561`](https://github.com/reddb-io/reddb/commit/20325619800be4a31eb0b7a7579bbc23a7e0f125) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support SQL UNION, INTERSECT, and EXCEPT over SELECT results, including ALL, compound ordering, and pagination.

- [#3240](https://github.com/reddb-io/reddb/pull/3240) [`d96193e`](https://github.com/reddb-io/reddb/commit/d96193ee8b2d1dddb655e2811387ddb7260b3d02) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support PostgreSQL `translate`, `split_part`, `ascii`, and `chr` through PGWire, including Unicode code points and negative field positions.

## 1.50.1

### Patch Changes

- [#3239](https://github.com/reddb-io/reddb/pull/3239) [`21c667a`](https://github.com/reddb-io/reddb/commit/21c667a79be96cd946aee807b6fe036a50e94531) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Set the source-built Docker image budget to 69 MiB and generate release notes from the last published stable tag.

## 1.50.0

### Minor Changes

- [#3214](https://github.com/reddb-io/reddb/pull/3214) [`64319d1`](https://github.com/reddb-io/reddb/commit/64319d1971bdc05c928e1b0b86be790c8683db65) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Pack complete append-only SQL rows into durable compressed checkpoint blocks, keeping tenant and hypertable partition boundaries and preserving logical reads and replication.

- [#3215](https://github.com/reddb-io/reddb/pull/3215) [`cb40867`](https://github.com/reddb-io/reddb/commit/cb40867aba726608a6a9758dd54a73faba86e824) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Skip LZ4 decoding for sealed metrics and hypertable rows outside a dashboard's time window during disk-backed scans. Expose skipped rows and LZ4 expansions in filtered count scan diagnostics.

- [#3213](https://github.com/reddb-io/reddb/pull/3213) [`9aaa614`](https://github.com/reddb-io/reddb/commit/9aaa614ae551c09542009d3e4cae3a5238ff0467) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Store eligible scalar time-series history in durable compressed checkpoint blocks and reclaim replaced row pages through the existing reader and checkpoint fences.

### Patch Changes

- [#3219](https://github.com/reddb-io/reddb/pull/3219) [`7a33dd5`](https://github.com/reddb-io/reddb/commit/7a33dd5cff7db7c974bb4aad803b62085b923f4f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Let tables opt into retention based on a declared timestamp column without changing existing schemas or row TTL behavior.

- [#2976](https://github.com/reddb-io/reddb/pull/2976) [`19b2c94`](https://github.com/reddb-io/reddb/commit/19b2c941acb5ed33fd79e177564774720f325424) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep failed SQL statements out of SELECT latency metrics.

- [#3225](https://github.com/reddb-io/reddb/pull/3225) [`441d08d`](https://github.com/reddb-io/reddb/commit/441d08d468755b56eb2c1a35479295934d646a73) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accept prepared LIKE patterns and FOR NO KEY UPDATE in PostgreSQL queries used by the NetBird store.

- [#3218](https://github.com/reddb-io/reddb/pull/3218) [`d422795`](https://github.com/reddb-io/reddb/commit/d42279523144bca650ea13d4d5c97ff62e5bc091) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep PostgreSQL wire column types consistent when the first result row contains NULL and a later row contains a typed value.

- [#3217](https://github.com/reddb-io/reddb/pull/3217) [`a70a90d`](https://github.com/reddb-io/reddb/commit/a70a90d1d6eeb113a1aaf8f62578b9c7b789652d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve declared SQL timestamp values in wildcard reads after reopening a stored database.

- [#3220](https://github.com/reddb-io/reddb/pull/3220) [`0d51d4c`](https://github.com/reddb-io/reddb/commit/0d51d4cfabe06e971dc7f5b49967847cb47c8469) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accept one-dimensional PostgreSQL bind arrays in equality predicates using `ANY`, including type inference for pgx and SQL NULL semantics.

- [#3232](https://github.com/reddb-io/reddb/pull/3232) [`a365ecf`](https://github.com/reddb-io/reddb/commit/a365ecfd6c4ccf2d7db68b0b765bd1c99be5aa9e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support PostgreSQL SELECT pagination with `FETCH FIRST` or `FETCH NEXT` and `OFFSET ... ROWS`, including zero-valued row limits.

- [#3231](https://github.com/reddb-io/reddb/pull/3231) [`312a882`](https://github.com/reddb-io/reddb/commit/312a8823a19508d323ac3f037007beae4911b8b1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support PostgreSQL `starts_with` and `strpos` in projections and filters, and measure SQL compatibility against a pinned PostgreSQL vocabulary corpus.

- [#3210](https://github.com/reddb-io/reddb/pull/3210) [`d04571b`](https://github.com/reddb-io/reddb/commit/d04571b1d633e4eba41fd49b2f34da73374560a5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Remove primary-local sealed time-series page addresses when restoring a replica from a logical base backup.

- [#3207](https://github.com/reddb-io/reddb/pull/3207) [`e93b15c`](https://github.com/reddb-io/reddb/commit/e93b15cd8fbd1e27e48c0dee3a2e4860ddbf6207) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Seal bounded Prometheus collections into reusable time-series blocks at paged checkpoints. Queries can read the projection after sealing and reopening while the transactional rows remain authoritative.

- [#3206](https://github.com/reddb-io/reddb/pull/3206) [`cf57e74`](https://github.com/reddb-io/reddb/commit/cf57e7477095530fe6739e05b046e23164438355) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Replicate `CREATE TABLE ... TENANT BY` through the logical WAL so running replicas install tenant isolation before applying the table's rows.

- [#3228](https://github.com/reddb-io/reddb/pull/3228) [`2dfbd43`](https://github.com/reddb-io/reddb/commit/2dfbd43d1b99b9038dc64b871cb9643aecd10d00) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse decompressed checkpoint blocks during time-bounded SQL scans, including COUNT(\*) queries on hypertables.

- [#3208](https://github.com/reddb-io/reddb/pull/3208) [`625d323`](https://github.com/reddb-io/reddb/commit/625d3231ff25a974a1ef779479fea3a252c16ed7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Read verified Prometheus blocks together with recent and late samples, and append new sealed batches without rewriting the previous batches.

- [#3212](https://github.com/reddb-io/reddb/pull/3212) [`b786319`](https://github.com/reddb-io/reddb/commit/b7863192bf84dc18a3f3489957c8577b8712022a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Recycle sealed metrics pages when retention expires samples in their batch, while preserving unaffected batches and reads of surviving samples.

## 1.49.4

### Patch Changes

- [#3201](https://github.com/reddb-io/reddb/pull/3201) [`28e25ca`](https://github.com/reddb-io/reddb/commit/28e25ca83a0adb1c9afbeda73a3510ef21552e92) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce grouped SQL COUNT(\*) scan overhead by preparing per-row arguments only for aggregates that read a column.

- [#3203](https://github.com/reddb-io/reddb/pull/3203) [`915d8e7`](https://github.com/reddb-io/reddb/commit/915d8e718fbd2b7420bb5feb7482c8504495bd5c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Make Prometheus remote write honor the configured replica commit policy and safely retry the original batch after an uncertain acknowledgement.

## 1.49.3

### Patch Changes

- [#3198](https://github.com/reddb-io/reddb/pull/3198) [`e494453`](https://github.com/reddb-io/reddb/commit/e494453f2d14d141be173b17e3da31cbe2b620bb) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Improve PostgreSQL wire compatibility for clients that use prepared statements, transaction savepoints, catalog introspection, CSV COPY, and logical subscriptions. Add protocol fixtures and a live comparison matrix against PostgreSQL 17, 18, and 19.

- [#3200](https://github.com/reddb-io/reddb/pull/3200) [`516d44a`](https://github.com/reddb-io/reddb/commit/516d44aece5cec7b32f9ab472168a7562c485f1a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve Prometheus staleness markers through restart so raw Grafana queries show missing readings as gaps, and honor the requested time on instant selectors.

## 1.49.2

### Patch Changes

- [#3197](https://github.com/reddb-io/reddb/pull/3197) [`689d799`](https://github.com/reddb-io/reddb/commit/689d799d247c32056fb31eb06267e059de43ad28) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce memory used to materialize single-column SQL GROUP BY results by sharing column names across output rows.

## 1.49.1

### Patch Changes

- [#3193](https://github.com/reddb-io/reddb/pull/3193) [`4abf8ac`](https://github.com/reddb-io/reddb/commit/4abf8ac35549dc7a1bd2dcc8874a60af601630f6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce the size of the x86-64 server image built from source by packing ELF relative relocations.

## 1.49.0

### Minor Changes

- [#3173](https://github.com/reddb-io/reddb/pull/3173) [`64b044e`](https://github.com/reddb-io/reddb/commit/64b044eaeafa98ba8518672a460272b6fd1af631) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Require Node.js 22 or newer for the RedDB npm packages.

### Patch Changes

- [#3180](https://github.com/reddb-io/reddb/pull/3180) [`868f97d`](https://github.com/reddb-io/reddb/commit/868f97d0f232f12acf211c8bbfdfdda8115199fa) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up SQL `GROUP BY` with a single `COUNT(*)` on integer keys by keeping counts inline and partitioning larger group tables.

## 1.48.10

## 1.48.9

### Patch Changes

- [#3166](https://github.com/reddb-io/reddb/pull/3166) [`a451a97`](https://github.com/reddb-io/reddb/commit/a451a97f41f8e2b81c146024567088d5c3a71ad3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce shortest-path allocations with predecessor tracking and add opt-in bidirectional BFS for indexed graph searches. The Rust shortest-path algorithm enum keeps its existing variants.

## 1.48.8

### Patch Changes

- [#3161](https://github.com/reddb-io/reddb/pull/3161) [`14d1130`](https://github.com/reddb-io/reddb/commit/14d113033bd60aeefa93aada62fbaa7de1acb3e8) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce embedded commit latency by skipping the group commit window for a solitary writer. Under sustained concurrency, gather returning writers into a shared WAL publication and start syncing as soon as the observed group is ready. On Windows, warm appends verify the database file identity with a metadata-only handle.

## 1.48.7

### Patch Changes

- [#3158](https://github.com/reddb-io/reddb/pull/3158) [`e108801`](https://github.com/reddb-io/reddb/commit/e108801965fd26898da239a9c7a33664873c729d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - On Windows, a single embedded writer can reuse its validated snapshot across WAL commits while it holds the same file protected from other writes. Opening and recovery still verify the snapshot checksum.

## 1.48.6

### Patch Changes

- [#3155](https://github.com/reddb-io/reddb/pull/3155) [`c0d12e7`](https://github.com/reddb-io/reddb/commit/c0d12e7f64639c3c634e7b9231d3c03e9321be95) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up unfiltered COUNT(\*) on embedded tables using exact collection metadata when the transaction can see all counted rows. Preserve row visibility checks for other snapshots.

- [#3142](https://github.com/reddb-io/reddb/pull/3142) [`7206f49`](https://github.com/reddb-io/reddb/commit/7206f496623484b2d8b4e0d2fa53c6d0cc7a267e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve signed numeric literals across repeated queries on the same connection. Filtered aggregates on declared tables resolve column positions once per statement and create a temporary directory only when a batch spills to disk.

  During an unindexed aggregate scan, discard definite integer equality mismatches before checking row visibility. Matching rows retain the usual visibility checks, and serializable reads and budgeted scans retain their existing visitation order.

  Accumulate ungrouped COUNT(\*) queries in one counter after each row passes its visibility checks and WHERE clause.

  Reuse the physical column positions and proven integer equality result during aggregate scans over rows with the same layout.

## 1.48.5

### Patch Changes

- [#3132](https://github.com/reddb-io/reddb/pull/3132) [`78ddc12`](https://github.com/reddb-io/reddb/commit/78ddc127bd80e31edf99c6a020b4925780fd0f65) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A periodic checkpoint asked for with `POST /checkpoint` and `{"defer_read_collections": true}` no longer copies a whole table, with every writer waiting, because a scan of that table is in progress. It leaves the table where the previous checkpoint published it, keeps the WAL holding its changes, and the next checkpoint writes them as a delta. After three uncut checkpoints the next ones wait for the readers first, and nothing is deferred once the WAL reaches 256 MiB or a quarter of resident memory. Checkpoints without the flag (operator, backup, snapshot, fork, memory pressure) never defer; checkpoints by write volume defer only with `RED_CHECKPOINT_DEFER_BY_VOLUME=true`.

  Changes that apply without the flag too:

  - Paged stores without bounded residency whose file has tree proofs (every file created by recent versions) now keep the WAL image of each write, as bounded-residency stores already did, so their checkpoints write a delta instead of copying a collection after any insert. Each write reads the in-memory file header once more to know whether the file has tree proofs.
  - Each checkpoint validates only the part of the WAL's page-ownership journal appended since the previous validation, instead of reading the whole WAL with the writers held.
  - A copy of a large table staged ahead of a checkpoint that turns out stale lets go of the table's base at once, so the checkpoint no longer takes its own staged copy for a reader of the table.
  - A delta given up because the table's reader left just then is tried once more instead of copying the table.
  - `POST /checkpoint` reads its body: a `defer_read_collections` that is not a boolean is answered with 400. An empty body or one that is not JSON is ignored, as before.

  New metrics: `reddb_checkpoint_reader_deferrals_total`, `reddb_checkpoint_deferred_collections`, `reddb_checkpoint_deferred_wal_bytes`, `reddb_checkpoint_forced_publications_total`.

## 1.48.4

### Patch Changes

- [#3146](https://github.com/reddb-io/reddb/pull/3146) [`da72b62`](https://github.com/reddb-io/reddb/commit/da72b62b32cfca2219cb0a1bb6de4579aafbcd56) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep cached SQL results for indexed integer ranges when an update affects only rows outside the queried range. Use `red vcs impact` to see which rows a query gains or loses between two committed database revisions.

## 1.48.3

### Patch Changes

- [#3140](https://github.com/reddb-io/reddb/pull/3140) [`49213a4`](https://github.com/reddb-io/reddb/commit/49213a4783c9d0b7318bafaf8c8f861c749fc0ff) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Group WAL publication for concurrent increments of the same replicated KV key while preserving each increment's result and replication bookmark.

## 1.48.2

### Patch Changes

- [#3137](https://github.com/reddb-io/reddb/pull/3137) [`0fe2d2f`](https://github.com/reddb-io/reddb/commit/0fe2d2f6c61bcbdb3f93320433398b92fe483863) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Use the same 16-byte UUID key for indexed writes and lookups. Preserve declared UUID columns when converting an embedded database to paged storage so indexed AND queries continue to find legacy rows after reopening.

## 1.48.1

### Patch Changes

- [#3133](https://github.com/reddb-io/reddb/pull/3133) [`2c9e649`](https://github.com/reddb-io/reddb/commit/2c9e649f8f98186e74af14e0773154ae8fed857e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Prevent concurrent writers from acknowledging divergent versions of a table row. Explicit commits validate through publication, and an autocommit UPDATE or DELETE reports a serialization conflict if another writer already owns the row version.

  Keep superseded row versions hidden from fresh readers while a stale transaction stages an UPDATE or DELETE.

## 1.48.0

### Minor Changes

- [#3101](https://github.com/reddb-io/reddb/pull/3101) [`24ec4af`](https://github.com/reddb-io/reddb/commit/24ec4af53b51b3230316442b8cec00c850031e43) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Serve opt-in collection resources at `/rest/v1` under the caller’s native session, collection policies and tenant. Read-only credentials can list and traverse published resources.

  Add opt-in caching of authorized table reads and publish tenant-scoped Blob Cache namespaces as keyed REST resources.

  Allow public lead submissions when an administrator publishes the collection and grants the visitor an INSERT policy. RedDB derives the tenant from the open form and returns the same empty receipt for new and repeated submissions.

  Administrators can publish tables and manage visitor access with `red rest`. Table reads support cursor pagination and related resources through `include`. Publications also support document relationships, bounded time-series reads, keyed KV reads and tenant-scoped queue deliveries. Per-database configuration controls activation, page sizes, rate limits and read caching.

  Persist row policies and browser sessions across cold starts. Revoking an active login also denies its next query on an open RedWire connection in another worker. Other logins by the same user keep their own sessions.

  When upgrading from a release with memory-only SQL policy definitions, reapply the application's policy migration before publishing its collections. Sessions issued by a memory-only server require a fresh login.

## 1.47.0

### Minor Changes

- [#3130](https://github.com/reddb-io/reddb/pull/3130) [`d08c0f5`](https://github.com/reddb-io/reddb/commit/d08c0f532998fede49fbc007ea49619d41301994) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Verify that native ASK tools, catalog counts, citations and conversation follow-ups respect the caller's tenant, collection and column permissions, and row-level policies across HTTP and RedWire.

### Patch Changes

- [#3125](https://github.com/reddb-io/reddb/pull/3125) [`a2edc52`](https://github.com/reddb-io/reddb/commit/a2edc52c67abe95372946ab18c33e6f037fdee35) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep WAL pulls available while synchronous writes wait for a replica ACK, including on two-vCPU deployments.

- [#3119](https://github.com/reddb-io/reddb/pull/3119) [`4aa5839`](https://github.com/reddb-io/reddb/commit/4aa5839033248a5400038afc34b86f8120cf9aed) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Replicate CREATE KV and its native collection contract to connected replicas before acknowledging dependent increments.

## 1.46.4

### Patch Changes

- [#3121](https://github.com/reddb-io/reddb/pull/3121) [`73162c2`](https://github.com/reddb-io/reddb/commit/73162c2a57fe9653fc0ada1a828140e2902f4c98) Thanks [@filipeforattini](https://github.com/filipeforattini)! - ASK can correct a malformed final SQL proposal once within the planning budget. Relative rankings select the requested row in one read-only query.

- [#3115](https://github.com/reddb-io/reddb/pull/3115) [`6a061ed`](https://github.com/reddb-io/reddb/commit/6a061ede73e358777288661ae509dc1a716a650f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Use native collection names and 64-bit IDs as indexed SQL join keys for VECTORREF and DOCREF columns.

- [#3113](https://github.com/reddb-io/reddb/pull/3113) [`f4e0f53`](https://github.com/reddb-io/reddb/commit/f4e0f53276018603c68f711b566c21b914dd0699) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Read back each new replica relay segment before acknowledging it. Replicas check retained relay segments on recovery and before promotion, and retry a failed relay write before advancing their replication cursor.

## 1.46.3

### Patch Changes

- [#3117](https://github.com/reddb-io/reddb/pull/3117) [`95d7e57`](https://github.com/reddb-io/reddb/commit/95d7e570d92f1ed76cecd8c29cbff268775ba028) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accept an optional trailing semicolon in an ASK tool query and keep validating the entire statement before execution.

- [#3116](https://github.com/reddb-io/reddb/pull/3116) [`cec7b66`](https://github.com/reddb-io/reddb/commit/cec7b66d82f29aec3f3739121270857875409b90) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `--no-create-if-missing` (and the new `REDDB_NO_CREATE_IF_MISSING=true`) now holds on the vault and bootstrap-preset boot path: a server that must reopen existing data refuses an empty or missing data path, or one holding only leftovers, with exit status 66 and a `RED_DATA_MISSING` message instead of creating a new empty database.

## 1.46.2

### Patch Changes

- [#3110](https://github.com/reddb-io/reddb/pull/3110) [`2dfcf04`](https://github.com/reddb-io/reddb/commit/2dfcf04b1acef87bea2ec83d836a291066d6b40e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - ASK now investigates factual questions with read-only database tools by default. It can discover collections without a matching schema keyword and compare their row counts under the caller's row-level policies. RedUI clients and RQL can continue a conversation using a caller-scoped continuation. The CLI prints the answer by default and shows executed tool steps with `--verbose`.

- [#3108](https://github.com/reddb-io/reddb/pull/3108) [`cf03b54`](https://github.com/reddb-io/reddb/commit/cf03b54ef0af54bce8e75c13e3eeac948eeabf94) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce repeated row copies in paged SQL joins and collection lookups during embedded snapshot recovery while preserving the compact file format.

- [#3112](https://github.com/reddb-io/reddb/pull/3112) [`9a8c50a`](https://github.com/reddb-io/reddb/commit/9a8c50af14358497f10aa3f403fe00436858b599) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Compare native references of the same type directly in SQL equality filters and use native collection and ID pairs for indexed joins over ROWREF columns.

- [#3109](https://github.com/reddb-io/reddb/pull/3109) [`9286db9`](https://github.com/reddb-io/reddb/commit/9286db967f53c82cd7fb082f3894165af0d80d91) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Replicate keyed replacements atomically and reuse the verified base backup when multiple replicas bootstrap at the same WAL position. A fresh replica reports a failed snapshot before serving reads.

## 1.46.1

### Patch Changes

- [#3105](https://github.com/reddb-io/reddb/pull/3105) [`dc40035`](https://github.com/reddb-io/reddb/commit/dc40035fc9e8ace53249c8ecf42340368c7ff7e1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Share a durable WAL write among concurrent increments on the same ordinary KV key with the same expiry. Each caller still receives its own counter value.

- [#3104](https://github.com/reddb-io/reddb/pull/3104) [`c6c1ff4`](https://github.com/reddb-io/reddb/commit/c6c1ff41850e255bc1a1f11b831870aa0ca767fb) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Validate SQL literals for native columns and preserve their declared value type during writes. UUID, MACADDR, IPADDR, reference and DECIMAL_TEXT columns now use their native representation. Malformed literals return a conversion error.

  Before upgrading a database that stored textual literals in affected columns, recreate the affected tables and their indexes in a fresh database and reload their values through the new writer. Existing rows and index keys are not rewritten on open. Mixing legacy text and native keys can invalidate uniqueness checks.

## 1.46.0

### Patch Changes

- [#3100](https://github.com/reddb-io/reddb/pull/3100) [`04b89ec`](https://github.com/reddb-io/reddb/commit/04b89ecab4aa9969f5728bd6f209ea336cb4d4e5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep integer steps exact in `KV INCR` and `KV DECR`, including values above
  2^53. Both commands reuse the selected row when updating an existing
  counter in ordinary in-memory KV collections.

## 1.45.0

### Minor Changes

- [#3093](https://github.com/reddb-io/reddb/pull/3093) [`eee0b27`](https://github.com/reddb-io/reddb/commit/eee0b2741b07dc3a1aa9240cdcca516660cc7ef1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Lease-fenced serverless writers with a paged store, including the vault store `red server --vault true` creates, can now keep recovery copies in object storage with a recovery point of at most 5 seconds. The mode is opt-in with `RED_SERVERLESS_WAL_ARCHIVE=true` and one-way: the first boot with it publishes a full generation and rewrites `HEAD.json` to format 2. Older binaries and boots without the variable then refuse to start from that head. Commits are still acknowledged on the local WAL fsync. The WAL is uploaded to the bucket in immutable, checksummed segments, at most once per 4-second window and only when there is new WAL. Physical generations copy every file needed to reopen the store, and `HEAD.json` records which writer epoch owns each WAL range. A new node restores the latest generation and replays the archived WAL after it. Restore fails closed on a missing, corrupted or foreign segment. A graceful shutdown uploads and verifies the whole WAL before it releases the lease. A successor that restored before taking the lease refuses to claim when the previous writer archived more WAL in the meantime. Uploads no longer block lease renewal. New `reddb_serverless_*` metrics report archive lag, archived LSN, upload errors and object PUTs. The S3 backend now reads every page of a bucket listing, so the first WAL retention pass may delete an older backlog beyond the first 1000 keys that listings used to hide. A 401 or 403 on a read is now an authorization error instead of a missing object. A failed or partial download no longer touches the existing file, because downloads land in a temporary file that is renamed into place only after a complete response. Uploads stream from disk instead of buffering the whole file, and every request now has a connect timeout and a stall timeout. With `RED_LEASE_REQUIRED=true`, boot now fails when the bucket accepts a write whose `If-Match` or `If-None-Match` no longer holds, as OCI's S3-compatible API does. The docs now say that the `remote_wal` commit policy is not available.

### Patch Changes

- [#3093](https://github.com/reddb-io/reddb/pull/3093) [`8cf1ec5`](https://github.com/reddb-io/reddb/commit/8cf1ec50138fc2c0c776b573ad66eb2a6f5aed13) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix two S3 backend defects that break the writer lease and serverless snapshot head on real object stores:

  - Read object versions with `curl -I` instead of `-X HEAD`. With `-X HEAD`, curl waits for the `Content-Length` body that a HEAD response never sends. Every version read of a non-empty object then blocked until the server dropped the connection, which takes minutes on Cloudflare R2.
  - Take the version installed by a conditional PUT from that PUT's own `ETag` response header instead of a follow-up HEAD. A writer that stalled between its PUT and the HEAD could adopt a successor's ETag and then overwrite the successor's lease or snapshot head with its next `If-Match`. A 2xx response without an `ETag` now fails closed.

  Add the opt-in `s3_conditional_writes_live` provider qualification test (`REDDB_S3_CAS_FIXTURE`). It checks create-only and versioned PUTs, conditional DELETE, concurrent compare-and-swap races and lease fencing against a real staging bucket. Cloudflare R2 passes it. The OCI Object Storage S3 Compatibility API ignores `If-Match` on PUT and DELETE, so it must not back `RED_LEASE_REQUIRED=true`.

## 1.44.0

### Patch Changes

- [#3095](https://github.com/reddb-io/reddb/pull/3095) [`43b2d7e`](https://github.com/reddb-io/reddb/commit/43b2d7e31191b086f1578916cffdb4ea9ce8a68d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Group durable single-row autocommit updates across tables and across distinct indexed integer primary keys in the same table. Share a WAL sync across compatible updates and confirm each commit after the batch is durable.

## 1.43.21

### Patch Changes

- Speed up paged joins between tables and documents. RedDB handles larger candidate batches and more pending document writes, reuses B-tree leaves across document lookups, and materializes only the fields needed for joins with simple column projections and sort keys.

## 1.43.20

### Patch Changes

- [#3077](https://github.com/reddb-io/reddb/pull/3077) [`d47a9bf`](https://github.com/reddb-io/reddb/commit/d47a9bfe631f8a524958f403593469f67ba34b7e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A query whose `WHERE` ends in expression predicates (`COALESCE(col, '') <= $1`, `UPPER(col) = 'X'`, `CAST`, `CASE`, arithmetic) no longer gives up the index: the plain conjuncts still pick the candidate rows through the paged BTREE, sorted or hash index, and the expressions are evaluated only on those candidates with the same evaluator, sort, limit and projection as the full scan. On 60k rows such a query went from ~700 ms to ~1.6 ms. Only pure functions qualify, and an expression under OR or NOT, before a plain conjunct, or without an indexed plain conjunct keeps the previous path.

  A parenthesised predicate now ends before any following clause: `WHERE a = $1 AND (b IS NULL OR b <= $2) ORDER BY id LIMIT 10` used to fail with "Unexpected token: ORDER (expected: =, <>, ...)".

## 1.43.19

### Patch Changes

- [#3054](https://github.com/reddb-io/reddb/pull/3054) [`f896642`](https://github.com/reddb-io/reddb/commit/f896642905130f6c2460ce22fa8ec85cd3eb17fd) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Range and IN reads through a paged BTREE index no longer wait for a checkpoint, and a checkpoint no longer waits for them: the postings and the overlay are read without the publication lock and checked against a generation the checkpoint bumps before it retires the overlay, and the candidate rows are read with no lock held. A range with no key between its bounds (`BETWEEN 5 AND 3`) answers no rows instead of panicking once a row of the table is resident.

## 1.43.18

### Patch Changes

- [#3049](https://github.com/reddb-io/reddb/pull/3049) [`b1c1604`](https://github.com/reddb-io/reddb/commit/b1c1604e46022b5965f71cdb40cebe07c13480c2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A lookup by key through a paged HASH index no longer waits for a checkpoint. It took the publication lock to see the published index and the in-memory overlay together, so every SELECT, UPDATE or DELETE by key that arrived during a checkpoint waited for the whole of it (about 1 s, every 5 minutes). It now reads the published postings without that lock and checks a generation the checkpoint bumps before it resets the overlay; it falls back to the fenced lookup whenever that read cannot vouch for its answer.

## 1.43.17

### Patch Changes

- [#3027](https://github.com/reddb-io/reddb/pull/3027) [`d1c26e4`](https://github.com/reddb-io/reddb/commit/d1c26e4c22942ebc69833b600bb5509256e183b4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A checkpoint publishes its data and its physical metadata in one catalog publication instead of two.

  - Each checkpoint of a disk-paged store used to publish twice: the data, then the physical metadata alone, paying the fixed cost of a publication (format fence, ownership records, catalog switch, manifest and header, their fsyncs) a second time. The metadata is now written before the data publication and goes out with it; nothing in it depends on the data publication. Writes committed after the checkpoint's cut stay in the WAL until the next checkpoint.

## 1.43.16

### Patch Changes

- [#3044](https://github.com/reddb-io/reddb/pull/3044) [`50b263a`](https://github.com/reddb-io/reddb/commit/50b263ae61ae4269631d41a7a87e698c819cc694) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The first checkpoint after a restart that follows ALTER TABLE ADD COLUMN no longer copies the table inside the writers' wait. Its indexes, including the internal COUNT projection, were published under the identity they had before the column was appended; every row keeps its key under the new identity, so the checkpoint applies its delta to those trees and publishes them under the new one. On a large table this copy held writers for 36 s.

- [#3045](https://github.com/reddb-io/reddb/pull/3045) [`ad0904c`](https://github.com/reddb-io/reddb/commit/ad0904c674b24a3419cb61900c76b89eb712dc81) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A parenthesised predicate is the same predicate: `WHERE completed_at IS NULL AND (id = $1)` and `... AND (id = $1 OR id = $2)` lower to the typed filter they have without parentheses, so SELECT, UPDATE and DELETE find their rows through the key and BTREE indexes instead of walking the table. UPDATE and DELETE also read a disjunction of equalities on one column through a BTREE index, as they read `IN (...)`. On a large table these statements took about 1 s each.

## 1.43.15

### Patch Changes

- [#3036](https://github.com/reddb-io/reddb/pull/3036) [`ee01146`](https://github.com/reddb-io/reddb/commit/ee011469049eaec4ae83dc7b3a30fc4e266dd24a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - On a store that keeps its tables on disk, UPDATE and DELETE find their target rows through BTREE indexes instead of walking the table, and `column IN (…)` is read through a BTREE index value by value (at most 64 values, no more rows than a range read admits).

## 1.43.14

### Patch Changes

- [#3035](https://github.com/reddb-io/reddb/pull/3035) [`636ef71`](https://github.com/reddb-io/reddb/commit/636ef71925e56d9fd92c18c28ad5e08c97986dd2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A store killed while it writes its WAL during a checkpoint opens again. The file then ends inside a page image, an ownership record or a commit batch; none of those is acted on before it is durable, so recovery treats the WAL as it was before that frame and undoes the pending checkpoint, instead of refusing to open ("incomplete WAL prevents ownership recovery").

## 1.43.13

### Patch Changes

- [#3029](https://github.com/reddb-io/reddb/pull/3029) [`5624e28`](https://github.com/reddb-io/reddb/commit/5624e28b924efd45aae5bd8c5f26f89c348ab34e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `SELECT c FROM t WHERE … GROUP BY c ORDER BY c LIMIT n` over a composite index whose columns are an equality prefix, `c` bounded by a comparison and then the column the rest of the filter bounds is answered by walking the index from group to group, reading a row or two of each, instead of walking the table. Each row is still checked against the complete filter; a group none of whose rows passes sends the statement back to the walk. `IS NOT NULL` now bounds a composite index after an equality prefix.

## 1.43.12

### Patch Changes

- [#3028](https://github.com/reddb-io/reddb/pull/3028) [`617b19a`](https://github.com/reddb-io/reddb/commit/617b19a0c5ccd35cc34badfed008d9924a293909) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A multi-row INSERT into a table that gained a column through ALTER TABLE ADD COLUMN keeps that column's values; they were stored as NULL. A GROUP BY puts rows that lack a grouped column (such as rows written before the column was added) in the NULL group instead of leaving them out.

## 1.43.11

### Patch Changes

- [#3024](https://github.com/reddb-io/reddb/pull/3024) [`34bebab`](https://github.com/reddb-io/reddb/commit/34bebab497ce7223ab2af3572593ea8515fad5ce) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A checkpoint that meets an open transaction writes a delta instead of copying the table, and the transaction's rows stay findable by index after it commits.

  - On a disk-resident table with indexes, any checkpoint taken while a transaction had uncommitted changes on the table copied the whole table, and so did every following checkpoint until the transaction ended. The checkpoint now defers those rows, writes the rest as a delta, and revisits the deferred rows at the next checkpoint, with index entries computed from the same image the data tree publishes.
  - Fixes a read bug: the index entries of rows written by a transaction that was open while a checkpoint ran were dropped from memory at the end of that checkpoint, so after the commit an index lookup did not find those rows until a later checkpoint copied the table (on 1.43.10: 0 of 50 rows found by index, 50 by a walk). Both the B-tree and hash indexes now keep the entries of the rows a checkpoint deferred.
  - Fixes index entries missing for good: when a table's very first checkpoint met an open transaction on it, the following checkpoints updated its data in place while keeping the indexes built before, and the table's first disk base was installed with indexes that lacked the transaction's rows (a lookup by key or index did not find them, a walk did). Such a table is now copied with its indexes until its rows are published.

## 1.43.10

### Patch Changes

- [#3022](https://github.com/reddb-io/reddb/pull/3022) [`f67f3ec`](https://github.com/reddb-io/reddb/commit/f67f3ecfd52984d63c0297db24fcb397eb2b0646) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The commit of an explicit transaction no longer walks a collection once for every row it wrote.

  - At commit, the check for other versions of each written row walked the whole collection, copying every resident row, once per written row. The other versions of all written rows now come from one walk of each collection. On a debug build, the commit of 6,000 updated rows in a 66,000-row table takes 0.19 s instead of 451 s.

## 1.43.9

### Patch Changes

- [#3020](https://github.com/reddb-io/reddb/pull/3020) [`f6ace2d`](https://github.com/reddb-io/reddb/commit/f6ace2d6b6506cf6e6caec30b48dd7d2a8b3ea96) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Aggregates read through indexes, and a checkpoint waits for scans before it holds writers.

  - An aggregate (`COUNT`, `SUM`, `MIN`, `MAX`, with or without `GROUP BY`) whose filter an index bounds to a small part of the table now reads the rows the index names instead of walking the table. `SELECT COUNT(*) ... WHERE id = 'x'` on a 146,000-row table takes 1 ms instead of 1 s.
  - A composite index bounds a range on both sides: `a = ? AND b = ? AND c >= ? AND c < ?` used only the first of the two conditions on `c`.
  - A checkpoint waits for the scans of the collections it is about to write before it holds writers, for as long as a read may run, instead of waiting three seconds with every writer held and then copying the table.

## 1.43.8

### Patch Changes

- [#3018](https://github.com/reddb-io/reddb/pull/3018) [`410da04`](https://github.com/reddb-io/reddb/commit/410da049895c9d3a431286cf1cf57d3184e00dac) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A statement that changes more rows than a checkpoint writes as a delta no longer leaves a large table to be copied whole. On a table of more than 65,536 rows, or one much larger than the statement, checkpoints by write volume are taken between the statement's chunks: an UPDATE of 12,800 rows of a 160,000-row table takes 7.9 s instead of 4.2 s, and the checkpoint after it takes 0.2 s instead of holding every writer for 5.6 s while it copied the table. Smaller tables keep the copy, which takes two or three seconds, and a statement on them is not slowed down.

## 1.43.7

### Patch Changes

- [#3016](https://github.com/reddb-io/reddb/pull/3016) [`f27d4c2`](https://github.com/reddb-io/reddb/commit/f27d4c2a7762bfcb87fe791ca46b2c1b2b4cb900) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A checkpoint no longer double-writes the published pages a delta rewrites in place. Their first images are already in the WAL before the file is touched, and recovery restores them for a generation that was not published, so the double-write frame protected them a second time at nine fsync calls for every 63 pages. A checkpoint that adds 800 rows across 20 tables makes about 100 fsync calls instead of 109 to 121.

## 1.43.6

### Patch Changes

- [#3014](https://github.com/reddb-io/reddb/pull/3014) [`b63e93f`](https://github.com/reddb-io/reddb/commit/b63e93fd8b748cc8f2b2bdc26b72e83bed5f0219) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A checkpoint writes a delta in about half the time. For every changed row it walked each tree from the root several times: to read the published image, to ask whether each index entry was there, and to insert each entry on its own. It now asks and writes each tree in key order, reaching a leaf once. A 200,000-row load into a table with a secondary index takes 50 s instead of 102 s, and the longest stretch with writers waiting is 1.0 s instead of 2.6 s.

  A checkpoint by write volume is no longer taken while a scan holds the table. It could not write a delta then and copied every row instead, with the writers waiting on it and the scan waiting too: after a restart, a COUNT of 379,000 rows and the first checkpoint did that to each other for more than thirty seconds, and again after the next restart.

## 1.43.5

### Patch Changes

- [#3012](https://github.com/reddb-io/reddb/pull/3012) [`47aec55`](https://github.com/reddb-io/reddb/commit/47aec55c131f10e60a61e786da50bd2b36f9c74d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A load into a large table no longer loses its delta on a store with a small page cache. The WAL references a delta is proven from were kept within a byte budget that, on a 256 MiB store, held about 4,300 rows: fewer than the delta. One statement arriving just under the volume trigger went past it, the references were dropped, and the next checkpoint copied the whole table. The references of one full delta are now always kept.

  A checkpoint taken at the start of a statement no longer stages that copy in durable batches while holding the publication lock: on a 362,000-row table it held every reader and writer of the store for minutes, and began again after each restart. It copies the collection itself, the same wait and many times shorter, and a staged copy now logs the collection and the reason.

  A checkpoint that does copy a table rebuilds its indexes in sorted runs however many it takes. Past the first run (about 120,000 rows on a 256 MiB store) every index entry was written one at a time: copying a 172,800-row table rebuilt its indexes for 14.3 s with every writer waiting, and takes 3.8 s.

## 1.43.4

### Patch Changes

- [#3010](https://github.com/reddb-io/reddb/pull/3010) [`67ff562`](https://github.com/reddb-io/reddb/commit/67ff562d7c554bccb1c245845dddf34205331e4d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A statement no longer takes a checkpoint by write volume between its own chunks: an UPDATE of 24,000 rows took 23.9 s instead of 10.6 s since 1.43.2, with every writer held through six checkpoints inside it.

  A header write no longer syncs the file twice: a checkpoint makes about ten fewer fsync calls.

## 1.43.3

### Patch Changes

- [#3008](https://github.com/reddb-io/reddb/pull/3008) [`8bb3315`](https://github.com/reddb-io/reddb/commit/8bb33158abbc1c3a9e02ec78d605d2493e21e988) Thanks [@filipeforattini](https://github.com/filipeforattini)! - B-tree searches no longer copy the keys they compare, a delete rebalances only when it has to, and an underfull leaf borrows until it is even with its sibling instead of one entry at a time. A checkpoint that applies a 2,048-row retention sweep holds writers about 30% less, and a load into a large table runs about 25% faster.

  The first checkpoint after a crash writes the replayed rows instead of copying every large table that had more than 1,024 of them: recovery keeps the WAL reference of each row it replays.

  A new table is first published by volume once it is large, instead of all at once at its first scheduled checkpoint (358,000 rows loaded in 19 s used to hold every writer for 13.6 s).

## 1.43.2

### Patch Changes

- [#3006](https://github.com/reddb-io/reddb/pull/3006) [`b740f5b`](https://github.com/reddb-io/reddb/commit/b740f5bab2b633f5de85d1f0111ce9efda60b856) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A flush no longer holds a second copy of the pages it writes through the double-write buffer. Since 1.43.0 it cloned each batch to separate the pages that skip the frame, which doubled the transient memory of a flush (9.4 MiB instead of 4.5 MiB for a 128 MiB dirty cache). The frames borrow their pages again.

## 1.43.1

### Patch Changes

- [#3004](https://github.com/reddb-io/reddb/pull/3004) [`d83fcdf`](https://github.com/reddb-io/reddb/commit/d83fcdf35741b786dc2e340f65f85fd79e115dfd) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A checkpoint is also due by write volume. A load into a large table used to pass the 8,192 changed rows a checkpoint writes as a delta long before the schedule or memory pressure asked for one, and the checkpoint that came then copied the whole table with every writer waiting: a 400,000-row load held writers for up to 39 s and one statement failed. A large collection is now checkpointed while its delta still fits (4,096 changed rows, or 512 when the WAL references a delta needs are nearly full); the same load holds writers for at most 3.4 s and never copies the table. Checkpoints taken this way less than 30 s apart log a warning, the way PostgreSQL's checkpoint_warning does.

  A table that crashes before its first checkpoint is read by key without walking its rows. After a kill with 358,000 rows only in the WAL, a 1,000-row INSERT took five minutes; it takes 0.1 s.

## 1.43.0

### Minor Changes

- [#3001](https://github.com/reddb-io/reddb/pull/3001) [`0b67758`](https://github.com/reddb-io/reddb/commit/0b6775882242ef435521c4fc1e43996bc5df5d88) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add USING CRON indexes for selective time-window queries on recurring schedules.

### Patch Changes

- [#3002](https://github.com/reddb-io/reddb/pull/3002) [`31015ac`](https://github.com/reddb-io/reddb/commit/31015acc384f4de52e7b419b68d6e19ab7f8ba30) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A checkpoint writes the pages of the generation it is building straight to their place instead of through the double-write buffer: nothing reads them before the manifest names them, and recovery releases them whatever they hold. A checkpoint that changed 20 of 173 small tables went from about 157 fsync calls to about 115. The catalog root, pages written after publication and pages that existed before keep the double-write path.

## 1.42.0

### Minor Changes

- [#2994](https://github.com/reddb-io/reddb/pull/2994) [`23d8814`](https://github.com/reddb-io/reddb/commit/23d881415694ea62c10b07fef1dabdb7f2d08f2e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - List scheduled occurrences within a time window with the `cron_occurrences` SELECT projection.

### Patch Changes

- [#2999](https://github.com/reddb-io/reddb/pull/2999) [`1f4b0f4`](https://github.com/reddb-io/reddb/commit/1f4b0f4639eb2621f70409b00fff08cc69d5d371) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A checkpoint no longer waits for one WAL sync per page it frees. While the new generation is unpublished, recovery ignores its retirements, so those records are queued behind the reservations and made durable with them before the manifest is written; a checkpoint that changed 20 of 173 small tables went from about 400 fsync calls to about 155. Retirements recorded after publication are awaited as before.

## 1.41.0

### Minor Changes

- [#2993](https://github.com/reddb-io/reddb/pull/2993) [`e67da84`](https://github.com/reddb-io/reddb/commit/e67da841c689b3addec85d280be9a23843eccd42) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add the native `CRON` column type with an optional IANA time zone default and per-row overrides. Use `cron_next` and `cron_overlaps` to query scheduled occurrences without running jobs.

### Patch Changes

- [#2995](https://github.com/reddb-io/reddb/pull/2995) [`ac721f4`](https://github.com/reddb-io/reddb/commit/ac721f4c95ca8a1648aa47820f0f51595a6648ad) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Version reclaim and retention no longer make a checkpoint copy a large collection. A checkpoint writes a collection's changes as a delta only up to 8,192 rows; reclaim took 512 rows a second, so over a large backlog every checkpoint copied the collection again with all writers waiting (two minutes for a 580,000-row ledger). On a collection above 32,768 rows, maintenance now takes 2,048 rows of each checkpoint's delta and continues after the checkpoint.

  `CREATE UNIQUE INDEX` checks the rows on disk for duplicates. It read only the rows in memory, so a table whose duplicates had been checkpointed got its unique index.

  A slow checkpoint also logs where its publication step spent the time (`checkpoint publication`).

## 1.40.10

### Patch Changes

- [#2991](https://github.com/reddb-io/reddb/pull/2991) [`d812496`](https://github.com/reddb-io/reddb/commit/d8124964684d6bb0a91f03329630f9f95d54e192) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Events removed by the control-event ledger's retention are now reclaimed from disk on a store that has VCS commits. Every applied migration creates a commit, and a commit pinned the history of the ledger like that of every other system collection: retention marked the events removed and none was ever freed, so the ledger of such a store only grew. The retention pass also stops handing already-removed events to its statement again on every tick, and resumes where its last pass ended.

## 1.40.9

### Patch Changes

- [#2988](https://github.com/reddb-io/reddb/pull/2988) [`dcd73d3`](https://github.com/reddb-io/reddb/commit/dcd73d36a8534d1b0523dcbbb47862c7605b2442) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A statement that changes rows now waits for a checkpoint in progress before it marks its table or opens its transaction, instead of waiting inside with both held. Reads by key of that table keep using the index during the checkpoint; they used to fall back to scanning the table, and a scan that outlasted the checkpoint made it publish the whole table again. Both waits are bounded, so a statement or a checkpoint that cannot get its turn goes ahead as before.

- [#2989](https://github.com/reddb-io/reddb/pull/2989) [`cdd5c0d`](https://github.com/reddb-io/reddb/commit/cdd5c0db76bb17530a7aa6e7bc402aa8755cb108) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A checkpoint that holds writers for 200 ms or more now logs how long each of its phases took (`checkpoint held writers`): WAL sync, collections, catalog, indexes, publication, WAL truncation and base installation.

- [#2989](https://github.com/reddb-io/reddb/pull/2989) [`ebfe69e`](https://github.com/reddb-io/reddb/commit/ebfe69e920719a63a231dd661b440715956b2898) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `SHOW CONFIG` lists values that are already on disk. Under bounded disk residency it only listed the rows still in memory, so a value set before the last restart was missing from the listing although the engine still applied it. A retention sweep that removes none of the rows it found expired, or whose statement fails, now says so in the log (at most once every ten minutes per collection); it used to fail silently.

## 1.40.8

### Patch Changes

- [#2986](https://github.com/reddb-io/reddb/pull/2986) [`e620236`](https://github.com/reddb-io/reddb/commit/e620236137c5f8c84073f410a449d5959e1564b0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Retention of the control-event ledger no longer walks the whole ledger over and over: a pass reads the events on disk in the order they were written and ends at the first one still inside the window. A full pass still runs after a start and every six hours. A collection that a checkpoint has to publish again in full now gets its pending COUNT projection in the same pass, instead of being published in full at every checkpoint until a background build caught up.

## 1.40.7

### Patch Changes

- [#2984](https://github.com/reddb-io/reddb/pull/2984) [`f69e155`](https://github.com/reddb-io/reddb/commit/f69e1550eda2e4d6ddac7881b651e417b30a5f61) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A page read that misses the cache no longer waits for a checkpoint in progress: it takes the published page from the file. A reader that waited kept the collection it was reading pinned for the whole checkpoint, and the checkpoint then published that collection again in full instead of applying its changes in place. A checkpoint also waits for a scan in progress in proportion to the size of the collection, and for a lookup to leave an index, before it falls back to publishing the collection again. Replacing a row by key, or deleting rows inside a transaction, no longer makes the next checkpoint publish the whole collection again either. The log line of a republished collection tells a changed index definition from a reader on an index and from a projection still being built.

## 1.40.6

### Patch Changes

- [#2982](https://github.com/reddb-io/reddb/pull/2982) [`e0bcd01`](https://github.com/reddb-io/reddb/commit/e0bcd010554f2d3e44c30f8aa2b212ce0eff78ef) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A delete of a disk-resident row no longer forces the next checkpoint to publish the whole collection again when a reader happened to hold the collection as the delete was logged. The confirmation that the removal is in the WAL was dropped in that case; it is now kept and applied by the next holder of the backing. The log line of a republished collection also names the exact reason the backing delta was refused.

## 1.40.5

### Patch Changes

- [#2980](https://github.com/reddb-io/reddb/pull/2980) [`1244389`](https://github.com/reddb-io/reddb/commit/1244389d421d4e6fea2be711c9d6334e8ed47547) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A checkpoint no longer copies a whole collection because a few hundred of its rows changed. The staged copy of a primary tree is made only when the incremental path lacks what it needs to apply the change in place (it was made past 512 changed rows), the WAL references that path relies on are budgeted from the page cache the store actually runs (about 660 row images store-wide before), it accepts up to 65,536 changed index entries, the pages of a replaced tree are returned from its proof inventory instead of being read one by one, and a collection that is republished in full is logged with the reason.

- [#2979](https://github.com/reddb-io/reddb/pull/2979) [`143c4bb`](https://github.com/reddb-io/reddb/commit/143c4bb367f80d8362d601fe9850ee27dcd7a375) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A tree with page proofs remembers the digests it has already proven and writes the proof entries of a generation once, when it is sealed, instead of walking and rewriting four proof pages on every page access. A checkpoint of a 120k-row indexed table goes from 10 s to under 5 s and an incremental checkpoint of 100 updated rows from 0.9 s to 0.4 s.

## 1.40.4

### Patch Changes

- [#2977](https://github.com/reddb-io/reddb/pull/2977) [`7adb726`](https://github.com/reddb-io/reddb/commit/7adb726f76499823e6030fd13489a89bf5ba20b0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Checkpoints no longer fill rebuilt indexes one posting at a time: the key index and secondary indexes are loaded from sorted runs, and page reservations and captured page images are made durable once before the first page reaches the file instead of once per page. A checkpoint that took 97 s on a 120k-row indexed table takes 10 s, and an incremental checkpoint about half as long.

## 1.40.3

### Patch Changes

- [#2973](https://github.com/reddb-io/reddb/pull/2973) [`6fa52f3`](https://github.com/reddb-io/reddb/commit/6fa52f3b17d4d9b4de56bd9d6192a361ae8806c3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Memory accounting no longer waits for segment locks. Every reservation and release samples the resident bytes of all collections, including from inside the callbacks of a scan that already holds a collection's read locks; with a writer queued on one of them the sample parked behind the writer while the writer waited for the scan. The sample now takes the locks only if they are free for it and otherwise reports the last value it measured, so it cannot join a lock cycle or wait behind a long write.

## 1.40.2

### Patch Changes

- [#2971](https://github.com/reddb-io/reddb/pull/2971) [`15f89f7`](https://github.com/reddb-io/reddb/commit/15f89f7d6f43e44bfea26c12151f049c3df902ed) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A queue read no longer deadlocks the server against a concurrent acknowledgement. Listing queue messages scans the collection under the segment read locks and reads each message's metadata from inside the scan; when an acknowledgement or delete queued for the same segment in between, the metadata read parked behind it while it waited for the scan, and neither proceeded. The acknowledgement holds the commit lock, so every login (which records a control event) hung behind it and readiness stayed degraded until the process was killed. The metadata point read now takes its locks without yielding to a queued writer, which also covers the other scans that read metadata per row (local reads with metadata, vector clustering, serverless snapshots).

## 1.40.1

### Patch Changes

- [#2969](https://github.com/reddb-io/reddb/pull/2969) [`3521176`](https://github.com/reddb-io/reddb/commit/3521176630213b5293bad921651ddda6d6bba65b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Declaring a column no longer leaves a table's indexes unread after the next restart. The identity of a HASH or BTREE index includes the collection's declared schema, so `ALTER TABLE … ADD COLUMN` (or declaring a first column on a collection that had none) moved it; the running process kept answering, and after a restart every lookup through the index walked the whole table until a checkpoint republished it. The tree published under the schema as it was before the columns were appended holds the same key for every row and is now read until the next checkpoint publishes the index under its current identity.

## 1.40.0

### Minor Changes

- [#2963](https://github.com/reddb-io/reddb/pull/2963) [`f13570b`](https://github.com/reddb-io/reddb/commit/f13570b7da4438c1d0500ba6a3d8bbc242a85f1e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - In bounded disk residency mode, checkpoints can prepare a large changed SQL table in batches. Independent transactions can commit between batches. The checkpoint verifies the table is still current before publishing it. Small, WAL-backed row changes can update compatible cold indexes incrementally, and repeated broad range queries can avoid redundant index probes during publication.

  Guarded page writes now clear only the double-write pages touched by the frame. Both superblock copies and the home pages still cross their durability barriers before cleanup.

## 1.39.21

### Patch Changes

- [#2961](https://github.com/reddb-io/reddb/pull/2961) [`6307064`](https://github.com/reddb-io/reddb/commit/63070647a618aec68782370a80c53c919ecd2a4c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `SHOW CREATE TABLE` and `DESCRIBE` read only the table they name. Both built the whole catalog first, which on a disk-resident store decodes every row of every collection while other statements wait: on a 6 GiB store either statement took about 50 seconds, whatever the size of the table asked for.

## 1.39.20

### Patch Changes

- [#2959](https://github.com/reddb-io/reddb/pull/2959) [`2894e19`](https://github.com/reddb-io/reddb/commit/2894e1959123a76546fc5e9b46aa2f6976cc6ff1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - After a restart that replays the WAL, a range read through a BTREE index could miss rows written since the last checkpoint: the index started with no record of them and answered from the published tree alone. It now starts from what recovery replayed, as the HASH index already did. Both indexes also relearn the rows removed since the last checkpoint, so a lookup whose published postings name one of them no longer walks the whole collection.

## 1.39.19

### Patch Changes

- [#2957](https://github.com/reddb-io/reddb/pull/2957) [`6ad344a`](https://github.com/reddb-io/reddb/commit/6ad344a3a1c72c3755c0b246ab239253b2c66050) Thanks [@filipeforattini](https://github.com/filipeforattini)! - An UPDATE that leaves a PRIMARY KEY or UNIQUE column as it was is no longer refused because another row already holds the same key. Engines before 1.39.11 did not check keys against rows on disk and could admit such a duplicate; since the check was added, every UPDATE of an affected row that named the key column (`SET id = id, ...`) failed with "primary key violated", including the ones that would repair it. A key the statement does not change cannot be newly violated, so that rule is skipped for the row. Taking a key another row holds, by UPDATE or INSERT, is refused as before.

## 1.39.18

### Patch Changes

- [#2955](https://github.com/reddb-io/reddb/pull/2955) [`b35ff4e`](https://github.com/reddb-io/reddb/commit/b35ff4e4260d23c37c180e256a18bd99d010a97f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Opening a store no longer takes a full checkpoint to build an index a user declared. `CREATE INDEX` over rows already on disk leaves the tree to the next checkpoint; if the server stopped before one ran, the next open took that checkpoint itself, covering everything the WAL replayed, before answering anything, health probes included. On a 4.8 GB store that was 26 minutes. Statements already read the collection while such an index is unbuilt, so the open now leaves it to the next checkpoint. Projections the runtime cannot read without are still built on open.

## 1.39.17

### Patch Changes

- [#2952](https://github.com/reddb-io/reddb/pull/2952) [`3c7218a`](https://github.com/reddb-io/reddb/commit/3c7218a0bcae93a219e39ca0cab46bebe3864272) Thanks [@filipeforattini](https://github.com/filipeforattini)! - History reclamation no longer stalls a table behind a long read of it. Removing a row from a collection's disk base excludes a walk of that base. The reclamation tick waited for the walk while holding the publication fence, so every UPDATE queued on the fence and every new read of the collection queued behind the waiting writer until the walk ended. Reclamation now gives a row five milliseconds and leaves the rest for a later pass.

- [#2951](https://github.com/reddb-io/reddb/pull/2951) [`4af1e0c`](https://github.com/reddb-io/reddb/commit/4af1e0cfdb449856045a3f208707a25770d5395b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A read no longer waits for the WAL to cache its result. When writes had been quiet, a cacheable SELECT published its own result to the durable cache tier: a WAL append that waited for an fsync, taken under the publication fence. The statement now keeps its result in memory and the cache sweeper promotes it to the durable tier, as it already did for results cached while writes were in flight. A lookup by key on a disk-resident table went from 2.6 ms to 1.1 ms.

- [#2953](https://github.com/reddb-io/reddb/pull/2953) [`4328e42`](https://github.com/reddb-io/reddb/commit/4328e4251290f3242fe947dab17d512a08957a37) Thanks [@filipeforattini](https://github.com/filipeforattini)! - After a restart, an UPDATE of a row that had been updated before no longer walks its whole table. The location of a row's live version is a hint kept in memory, so after a restart no row whose live version sits in the disk base had one, and each such row cost a walk of the collection the first time a statement resolved it, with other UPDATEs of the table queued behind. The first walk now records the live version of every row it passes, so a table pays for one walk after a restart instead of one per row.

## 1.39.16

### Patch Changes

- [#2949](https://github.com/reddb-io/reddb/pull/2949) [`6a0078d`](https://github.com/reddb-io/reddb/commit/6a0078d47d82bb178cd9ad1cdcca07222454edd9) Thanks [@filipeforattini](https://github.com/filipeforattini)! - One slow index read no longer stalls every other statement. A B-tree range that matches a sizeable part of its table (more than one row in 32, and more than 64 rows) is now answered by walking the table: each candidate is a separate verified read of its row, about thirty times the cost of the same row in a walk, and the read held the publication fence throughout. On a 56,000-row table with two distinct values in the leading index column, the statement went from 12 s to about 1 s, and a `SELECT 1` issued meanwhile from 4 s to 12 ms. When one index is declined for that reason, the next index that matches the statement is tried before the table is walked, so an overlap test (`opened < $1 AND closed > $2`) is answered by whichever bound is selective. Statements also stopped taking that fence on their way in and out: the list of versioned collections is read once per state of the versioning settings, and a result that finds the fence busy is simply not cached.

## 1.39.15

### Patch Changes

- [#2947](https://github.com/reddb-io/reddb/pull/2947) [`8a79194`](https://github.com/reddb-io/reddb/commit/8a79194ef27c6932109fec9f1a60b8c6e3ac8014) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A statement in flight on one table no longer turns reads of other tables into scans, and a read of the same table waits for it instead of scanning. An autocommit UPDATE or DELETE now names the collection it changes, so only readers of that collection treat it as a writer their indexes may be behind. A single-table statement outside a transaction that finds such a writer hidden from its snapshot waits up to 100 ms for it to finish and reads a fresh snapshot, which takes milliseconds where the scan took seconds.

## 1.39.14

### Patch Changes

- [#2945](https://github.com/reddb-io/reddb/pull/2945) [`39eb6ea`](https://github.com/reddb-io/reddb/commit/39eb6ea68df3e19734f1d7ab48c6962938e496fa) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Concurrent INSERTs no longer turn indexed reads into table scans. A reader gave up on every index whenever any statement was in flight or had started since its snapshot, including autocommit inserts on other tables: with four connections inserting, a lookup by id on a 45k-row table went from 2 ms to 650 ms. An insert adds index entries and removes none, so it now only covers the window between publishing its row and its index entries, on its own collection, and a reader waits a few milliseconds for the inserts it can see to finish instead of scanning. Updates, deletes, explicit transactions and replayed changes keep the previous rule.

## 1.39.13

### Patch Changes

- [#2943](https://github.com/reddb-io/reddb/pull/2943) [`e6a2532`](https://github.com/reddb-io/reddb/commit/e6a2532e53c5fada990c9dfd8195e3e67608c3b0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Retention and MVCC reclaim keep up on a busy node. Their background ticks only tried the publication fence and skipped the tick whenever a statement held it, so under sustained load they almost never ran: a table with a retention window kept growing and old row versions were not reclaimed. A tick now waits up to 50 ms for its turn.

- [#2942](https://github.com/reddb-io/reddb/pull/2942) [`f4cc63f`](https://github.com/reddb-io/reddb/commit/f4cc63fa3c0b21ec324d12bf7ef98e1f68c73fa3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Index overlay memory accounting no longer walks the overlay. Every statement refreshes memory accounting, and the HASH and BTREE overlays recounted every entry changed since the last checkpoint each time: with 138k changed rows a `SELECT 1` took 11.6 ms instead of 1.4 ms, and the cost kept growing until the next checkpoint. The total is now kept current as entries change.

- [#2941](https://github.com/reddb-io/reddb/pull/2941) [`a86bdeb`](https://github.com/reddb-io/reddb/commit/a86bdeb235152c493a648707c24c582198680fa8) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `SELECT ... WHERE <indexed column> = <value>` no longer walks the whole collection when no row has the value. An empty answer from the HASH index was treated as "index unusable" and fell back to a full scan, so every existence check on a large table cost seconds. The index answer is now final when the literal has the declared type of the column and no index mutation raced the lookup, which is what UPDATE and DELETE already did.

## 1.39.12

### Patch Changes

- [#2939](https://github.com/reddb-io/reddb/pull/2939) [`6400d5a`](https://github.com/reddb-io/reddb/commit/6400d5a507a9678b75a41f832fe97a2f0b888b91) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix UPDATE, DELETE and unique-index checks missing rows after a crash (1.39.11 regression). The HASH index overlay introduced in 1.39.11 started empty for a collection with a disk base, so rows recovery replayed from the WAL were unknown to it: a statement that reached them by an indexed key found nothing until the next checkpoint. The overlay now starts from the rows resident at boot.

## 1.39.11

### Patch Changes

- [#2935](https://github.com/reddb-io/reddb/pull/2935) [`c6e4e00`](https://github.com/reddb-io/reddb/commit/c6e4e0064dcdeec2bced4485176a28e9b8623a45) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix a second deadlock between a checkpoint and readers of an on-disk collection: the checkpoint waited for the collection base (to append in place, or to install the new base) while holding the pager ownership epoch, and a reader holding that base waited for the epoch to load a page. The in-place append now declines a base that stays in use, and the new base is installed after the epoch is released.

- [#2929](https://github.com/reddb-io/reddb/pull/2929) [`3ffffd6`](https://github.com/reddb-io/reddb/commit/3ffffd6be701fbf9fe0c25da328d5db4a1100d57) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix checkpoints rewriting a whole collection after a batch insert on paged stores without bounded residency: once the base is immutable the batch skips the published tree, and its WAL images were not retained for the incremental checkpoint.

- [#2928](https://github.com/reddb-io/reddb/pull/2928) [`faaf01b`](https://github.com/reddb-io/reddb/commit/faaf01b9b33e2a920ff32afd53de8a03cc736acc) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A checkpoint again leaves the WAL empty: the physical metadata record it publishes is folded into the same checkpoint, so offline compaction and scrub accept a checkpointed store.

- [#2933](https://github.com/reddb-io/reddb/pull/2933) [`ee10933`](https://github.com/reddb-io/reddb/commit/ee10933a1a9f64d185c64cc9ca690a248f517c45) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Checking a PRIMARY KEY or UNIQUE constraint against rows on disk uses a HASH index over the same columns when one exists, instead of a pass over the collection. The constraint's own rule still decides the conflict.

- [#2936](https://github.com/reddb-io/reddb/pull/2936) [`c17b417`](https://github.com/reddb-io/reddb/commit/c17b417453c23da60a7a9dbd6e06986984682457) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The on-disk `PRIMARY KEY`/`UNIQUE` check no longer holds a scan allowance while it probes the key index. Under sustained concurrent writes that allowance left no room for the probe and inserts failed with "index probe workspace exceeds the shared memory budget".

- [#2926](https://github.com/reddb-io/reddb/pull/2926) [`baeab76`](https://github.com/reddb-io/reddb/commit/baeab76379c01e46242a04a134417abced1b4088) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Configuration reads are cached per state of `red.config`: statements no longer queue behind a checkpoint or a long index read just to check a setting.

- [#2931](https://github.com/reddb-io/reddb/pull/2931) [`0c74693`](https://github.com/reddb-io/reddb/commit/0c74693cf172dc875ee98c0899b0ce46df6b7626) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Paged HASH index lookups no longer walk the collection before the first checkpoint: while a collection has no disk base, the resident overlay holds every row and answers alone. This also keeps batch loads into tables with a PRIMARY KEY or UNIQUE constraint linear.

- [#2920](https://github.com/reddb-io/reddb/pull/2920) [`a28a4fa`](https://github.com/reddb-io/reddb/commit/a28a4fa3a9b9b88fdba13e59021aa8562af716e3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Paged HASH index lookups no longer walk every resident row of the collection: resident changes are tracked in an overlay, like the paged BTREE index.

- [#2923](https://github.com/reddb-io/reddb/pull/2923) [`71a1b69`](https://github.com/reddb-io/reddb/commit/71a1b6906f1efaae48d99ce0b1ce0334796d30eb) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The live-version hint also resolves rows a checkpoint moved to disk, so resolving a logical row id stays a point read after eviction.

- [#2918](https://github.com/reddb-io/reddb/pull/2918) [`32e0203`](https://github.com/reddb-io/reddb/commit/32e020301413cac6ff70732262accbfcf5127714) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix a regression where any autocommit INSERT turned every indexed SELECT and every UPDATE/DELETE target lookup in the database into a full scan until the next UPDATE, DELETE or explicit transaction.

- [#2903](https://github.com/reddb-io/reddb/pull/2903) [`ea48b69`](https://github.com/reddb-io/reddb/commit/ea48b696dcd03075c41cfa0da4b8c56b3e6fba8e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The indexed-mutation gate is scoped to one collection: a write on one table no longer forces UPDATE/DELETE target selection on other tables to scan.

- [#2919](https://github.com/reddb-io/reddb/pull/2919) [`1634d53`](https://github.com/reddb-io/reddb/commit/1634d5372c29c84f6319dcc54c36e3b143ae3ccc) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix PRIMARY KEY and UNIQUE constraints being ignored for rows that live on disk in bounded disk residency: duplicates were accepted and ON CONFLICT inserted a second row after a checkpoint and restart.

- [#2934](https://github.com/reddb-io/reddb/pull/2934) [`0bb4260`](https://github.com/reddb-io/reddb/commit/0bb42602769d665297b64086d58e0230d96d9739) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix a deadlock that left the server idle and unready: a read that had to load a page of a proof-carrying tree waited for the pager ownership epoch while holding the tree proof lock, and a publication (checkpoint, registry flush, count projection step) holding that epoch waited for the same lock to seal the tree.

- [#2921](https://github.com/reddb-io/reddb/pull/2921) [`269e47c`](https://github.com/reddb-io/reddb/commit/269e47c10fd271f399bfc0d6385408c599fe864e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - /health/ready now reports how many executions outlived their deadline and where the longest-running ones came from when it answers handler_deadline_exceeded.

- [#2922](https://github.com/reddb-io/reddb/pull/2922) [`145d36c`](https://github.com/reddb-io/reddb/commit/145d36ceb26971eef7374307848afbc2a0bc662a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Listing red.collections no longer reads the payload of every collection when only inventory columns such as name and entities are selected.

- [#2915](https://github.com/reddb-io/reddb/pull/2915) [`4776be8`](https://github.com/reddb-io/reddb/commit/4776be8b1fdd09a832a16236d309359ce261f266) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix `truncated native payload` when replaying WAL records, restoring backups or applying replication frames written before store format V14: the branch provenance tail is now optional on read.

- [#2911](https://github.com/reddb-io/reddb/pull/2911) [`55180ec`](https://github.com/reddb-io/reddb/commit/55180ec68f6f44a9e95914cc39d46d68dd0a8bb3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Overdue-execution warnings now also name HTTP executions: the route
  (`HTTP POST /query`) and the statement, repeated every minute while the
  execution stays stuck. Before, only wire executions carried a statement and
  HTTP ones were logged as `<unlabelled execution>` ([#2908](https://github.com/reddb-io/reddb/issues/2908)).

## 1.39.10

### Patch Changes

- [#2909](https://github.com/reddb-io/reddb/pull/2909) [`14788a3`](https://github.com/reddb-io/reddb/commit/14788a39340227c0762f1a65a39f0b23efed5b0b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - The execution watchdog now says what it is waiting for. When an execution
  outlives its deadline and is still running, the server logs a warning with the
  statement (redacted like the slow-query log) and how long it has been running,
  repeats it every minute while it stays stuck, and logs when it finishes. A
  server that degraded readiness with `handler_deadline_exceeded` while its
  process sat idle gave no way to tell which statement was blocked ([#2908](https://github.com/reddb-io/reddb/issues/2908)).

## 1.39.9

### Patch Changes

- [#2906](https://github.com/reddb-io/reddb/pull/2906) [`49d1ed7`](https://github.com/reddb-io/reddb/commit/49d1ed7ad309ac9294ce0b048f7d53ab9754bb9c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Stop scanning the whole collection to find a row that changed since the last
  checkpoint: the paged hash index no longer treats the posting of a row it saw
  removed as proof of an incomplete index, and resolving a logical row id under a
  snapshot returns the live version directly when the reader can see it. On a
  50k-row table an `UPDATE ... WHERE id = ?` of an already-updated row drops from
  250-490 ms to 4 ms.

  `red.control_events` now has native retention: `control_events.retention` /
  `REDDB_CONTROL_EVENTS_RETENTION` (default `7d`, `off` disables).

## 1.39.8

### Patch Changes

- [#2896](https://github.com/reddb-io/reddb/pull/2896) [`010bfb8`](https://github.com/reddb-io/reddb/commit/010bfb8d863bb1be2e781c6d6874129da673628e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - **UPDATE-heavy tables reclaim superseded versions again after a migration or VCS commit** ([#2895](https://github.com/reddb-io/reddb/issues/2895)): every VCS commit pins its snapshot horizon for the store's lifetime, and those pins are restored on every open. Every `APPLY MIGRATION` records such a commit. The paced MVCC collector and `VACUUM` used that global horizon for every collection, so after the first commit no superseded row version created afterwards could ever be reclaimed, in any collection. On a staging control store, heartbeat tables updated every 15–60 s kept 12k–24k physical versions for 1–6 live rows, and the file reached 4.2 GiB in 3.5 days.

  Commit pins now protect only the history that `AS OF` can address: versioned collections and internal `red.*` / `red_*` metadata. Other collections reclaim against open transactions and captured statement snapshots only, so open snapshots keep their MVCC guarantees. The decision is made inside the publication fence that also serializes `vcs.set_versioned`. Existing files need no migration: their retained history becomes reclaimable once the new binary runs.

  Indexed point lookups on those tables were slowed by the same history: the paged HASH lookup also visits every resident version. With reclamation working again, they read O(1) stored records. `EXPLAIN` also stops reporting the whole collection as the `index_seek` estimate: the seek now carries its predicate's estimate.

## 1.39.7

### Patch Changes

- [#2893](https://github.com/reddb-io/reddb/pull/2893) [`0114b3f`](https://github.com/reddb-io/reddb/commit/0114b3f9037c03f6c8747ad66c54cdc28de59e03) Thanks [@filipeforattini](https://github.com/filipeforattini)! - **Live queue waits no longer stall on storage, and shutdown releases parked waits**: the RedWire live queue wait (`QueueWaitOpen`) ran its storage probes directly on a tokio worker. Those probes are `group_read`, whose lease reclaim publishes to the WAL under the vault publication lock, and the delayed-message scan. A probe held up by a lock could therefore pin the worker and keep the wait from timing out; in staging a `wait_ms=30000` wait only resolved at SIGTERM, about 88 s after it parked.

  Each probe now runs on the blocking pool under the shared execution admission and is bounded by the wait deadline, so the wait times out on schedule even while a probe is stalled. The park itself still holds no permit and no OS thread.

  Graceful shutdown (SIGTERM / SIGINT / admin shutdown) now cancels the queue-wait registry first, so parked `QUEUE READ … WAIT` and live waits resolve as `cancelled` immediately instead of hanging until the process exits.

- [#2892](https://github.com/reddb-io/reddb/pull/2892) [`0128ae7`](https://github.com/reddb-io/reddb/commit/0128ae7bc630474325fa53672a4543641fd84392) Thanks [@filipeforattini](https://github.com/filipeforattini)! - **Parked queue waits no longer trip the execution watchdog** (v1.39.6): since [#2887](https://github.com/reddb-io/reddb/issues/2887) every RedWire execution armed a watchdog ticket that degraded `/health/ready` to 503 (`handler_deadline_exceeded`) once it outlived `execution_queue_timeout`. A consumer long-polling with `QUEUE READ … WAIT 30000ms` on an empty queue parks for its full WAIT by design, so it reached the 30 s deadline every cycle and Kubernetes restarted the pod repeatedly.

  A watchdog ticket is now suspended while its worker is intentionally parked in a queue wait, and the deadline restarts from zero when work resumes. Only the park is exempt: the queue probes still count, and an execution genuinely stuck in engine work still degrades readiness after the deadline and recovers only when it finishes. RedWire's completion guard is now owned by the blocking worker (it records the end of engine work, not of the session future), and the per-execution deadline marker is cancelled as soon as the execution settles instead of sleeping out the full deadline.

## 1.39.6

### Patch Changes

- [#2887](https://github.com/reddb-io/reddb/pull/2887) [`0e046c0`](https://github.com/reddb-io/reddb/commit/0e046c0cd8743e6b2921926b59ef768fb2dd7e5b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - **RedWire executions join the shared execution watchdog**: a wire execution that outlives `execution_queue_timeout` now marks the shared watchdog aggregate, degrading `/health/ready` to 503 exactly like an HTTP handler that overruns `handler_timeout`. Kubernetes readiness probes observe a wedged wire worker and the pod self-heals via restart, instead of answering ready forever while a single stuck execution holds its admission permit and saturates the execution queue (`execution_queue_timeout`, `active:1` fixed, queue full).

  The watchdog moved from the HTTP server to the runtime (`reddb_server::runtime::execution_watchdog`): HTTP and RedWire now arm tickets against the same aggregate, and the runtime exposes it for any future transport. Ticket markers run on their own task at the deadline; the worker-owned completion guard records the eventual finish race-safely.

## 1.39.5

### Patch Changes

- [#2881](https://github.com/reddb-io/reddb/pull/2881) [`5724890`](https://github.com/reddb-io/reddb/commit/5724890cd78e83e41dd26415538688ab70b484ee) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep metadata-only DDL publication bounded by avoiding an unrelated full payload checkpoint after cold WAL replay.

## 1.39.4

### Patch Changes

- [#2879](https://github.com/reddb-io/reddb/pull/2879) [`5c19d10`](https://github.com/reddb-io/reddb/commit/5c19d107c5a354e074801716a50e033a45799186) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Cancel cooperative RedWire queries when their client session disconnects so execution permits are returned instead of leaving the server at capacity.

## 1.39.3

### Patch Changes

- [#2877](https://github.com/reddb-io/reddb/pull/2877) [`3049947`](https://github.com/reddb-io/reddb/commit/3049947ba5c1155a8911e16f8ccb47cafd1e3af5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve executable permissions for native platform binaries across npm registry packaging and installation.

## 1.39.2

### Patch Changes

- [#2874](https://github.com/reddb-io/reddb/pull/2874) [`c71c2dd`](https://github.com/reddb-io/reddb/commit/c71c2ddaf805ab9b9abe1556b80cc265bacfcdf5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Remove the private WAL replay workspace after successful offline recovery while preserving interrupted recovery evidence.

## 1.39.1

### Patch Changes

- [#2864](https://github.com/reddb-io/reddb/pull/2864) [`e1d7a3c`](https://github.com/reddb-io/reddb/commit/e1d7a3cbdcbd46d45a9379086635673055425036) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow offline compaction and canonical config migration to retire derived TurboQuant `.tv` snapshots while preserving the source generation and rejecting every other non-empty support-layout artifact.

## 1.39.0

### Minor Changes

- [#2862](https://github.com/reddb-io/reddb/pull/2862) [`6866608`](https://github.com/reddb-io/reddb/commit/6866608abd9fa453a74fb3aa673e20b52217ed8e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add an explicit offline canonical-wins repair for stores where both `red_config` and `red.config` are populated, preserving the source and validating the rewritten generation before publication.

## 1.38.0

## 1.37.0

## 1.36.11

## 1.36.10

### Patch Changes

- [#2853](https://github.com/reddb-io/reddb/pull/2853) [`95037f4`](https://github.com/reddb-io/reddb/commit/95037f4cef0677f5738d247c880f9f0837d098b6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Prepare legacy no-resume catalogs on the isolated compaction output before canonical config migration.

## 1.36.9

### Patch Changes

- [#2851](https://github.com/reddb-io/reddb/pull/2851) [`06fa3d5`](https://github.com/reddb-io/reddb/commit/06fa3d58ffb90a0b3f29a22d54d08d5ab01c6e26) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Cancel detached HTTP executions so disconnected clients cannot strand server capacity while readiness remains healthy.

## 1.36.8

### Patch Changes

- [#2849](https://github.com/reddb-io/reddb/pull/2849) [`90d07ac`](https://github.com/reddb-io/reddb/commit/90d07ac6674b5fff00c78d0e8c782c2f96b01918) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve and report historical `red_config` recovery correctly when the single legacy root is empty, while proving that persisted legacy row identities reopen canonically as `red.config`.

## 1.36.7

### Patch Changes

- [#2847](https://github.com/reddb-io/reddb/pull/2847) [`b276f15`](https://github.com/reddb-io/reddb/commit/b276f15ca21ca5200c4ff2b8212c4935e3db51d0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Report the reconciled collection and preserved record count when canonical WAL recovery promotes a single historical `red_config` identity, so operators can verify that the physical migration retained its configuration inventory.

## 1.36.6

### Patch Changes

- [#2844](https://github.com/reddb-io/reddb/pull/2844) [`f25f64d`](https://github.com/reddb-io/reddb/commit/f25f64d09a3bfe88b70343f33eb1a6d5dec335f4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow canonical configuration recovery to replay pending WAL when a historical database contains only the populated `red_config` resume identity. Promote that single root to `red.config`, normalize its legacy keys, and preserve the source database and WAL unchanged.

## 1.36.5

### Patch Changes

- [#2842](https://github.com/reddb-io/reddb/pull/2842) [`eb3217b`](https://github.com/reddb-io/reddb/commit/eb3217b505a8c2ca4d5bf69e75f72273ede03078) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Rebuild persisted HASH and BTREE runtime indexes on cold open with a new generation identity. Fall back to source scans while physical index artifacts are not queryable, including when a stale miss exists in the result cache.

## 1.36.4

### Patch Changes

- [#2840](https://github.com/reddb-io/reddb/pull/2840) [`2d08274`](https://github.com/reddb-io/reddb/commit/2d08274519767111f173a4ab037a5af8478b92af) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve literal, parameterized, HASH, and BTREE lookups for long text identifiers after recovery from an interrupted MVCC checkpoint publication.

## 1.36.3

### Patch Changes

- [#2838](https://github.com/reddb-io/reddb/pull/2838) [`a4deec3`](https://github.com/reddb-io/reddb/commit/a4deec337f60b548c30dc0e3e8fae6c66419e44d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow canonical configuration recovery to migrate historical databases that contain only the populated `red_config` identity, preserving its complete tree as `red.config`; treat canonical-only databases as already migrated and continue to fail closed on missing or ambiguous identities.

## 1.36.2

### Patch Changes

- [#2836](https://github.com/reddb-io/reddb/pull/2836) [`dad1ced`](https://github.com/reddb-io/reddb/commit/dad1cedec6d7ab5961fa9298f255f6e0f93963e3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve all configuration records when offline compaction retires the obsolete physical `red_config` collection: promote the complete populated tree into an empty `red.config` identity, report the migrated records, and fail closed when both identities contain data.

## 1.36.0

## 1.35.0

### Minor Changes

- [#2813](https://github.com/reddb-io/reddb/pull/2813) [`2659ad5`](https://github.com/reddb-io/reddb/commit/2659ad5757565c1217bd0d25a068fe68d11e4c71) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Bind native paged data, indexes, retired generations and double-write recovery to independently sealed catalog and superblock authority. Reject checksum-valid stale pages and recovery frames before they can replace current data, and preserve recovery evidence after interrupted writes. Preparing a legacy store also authenticates retained generations without moving their data or releasing active readers. Older readers reject the new required capabilities at open.

  Guarded readers and writers also reject a truncated reserved double-write area before serving surviving stale home pages, without consuming recovery evidence.

  Preserve streaming MCU recovery for legacy files, and reject prepared batches or incompatible read budgets before they can bypass guarded recovery.

  Keep initial tree insertion separate from the existing-tree buffers so cold multimodel checkpoints can allocate generation proofs on ordinary worker stacks.

  Upgrade notes: legacy files remain readable and keep their existing addresses during preparation. Once a store enables the new catalog, tree-proof or double-write publication capabilities, older readers reject it at open. Retain a verified pre-upgrade backup; downgrading requires restoring that backup or exporting verified data into a compatible store. Reverting the application binary does not downgrade the file. Existing Rust `DatabaseHeader` struct literals and exhaustive `DatabaseHeaderError` matches remain source compatible; publication extensions use additive accessors and a separate error type.

  The existing header decoder keeps rejecting publication-specific capabilities even when an older engine links this newer file codec. Participating engines use the explicit publication-aware decoder, which validates catalog and recovery extensions before page access.

  The legacy sidecar reversion tool also refuses these capabilities before modifying the store or deleting its retained backup.

### Patch Changes

- [#2827](https://github.com/reddb-io/reddb/pull/2827) [`5c5b9ce`](https://github.com/reddb-io/reddb/commit/5c5b9ce1e3ae629863a6722413438891c7043b6f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reject cyclic overflow page chains with an explicit corruption error so reads and recovery cannot spin forever.

- [#2825](https://github.com/reddb-io/reddb/pull/2825) [`a03bbe8`](https://github.com/reddb-io/reddb/commit/a03bbe8c46c3642f2a3d1abab4339ba92412bd5f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Persist batch idempotency receipts in `red.batch.idempotency` in the same transaction as the inserted rows. Retries after a lost response, process restart, or writer takeover now replay the committed response without duplicating data.

- [#2828](https://github.com/reddb-io/reddb/pull/2828) [`57652d2`](https://github.com/reddb-io/reddb/commit/57652d23755ad9923363266be75361b6491facac) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Archive and hash an immutable checkpoint cut so concurrent updates, DDL, and vacuum cannot publish an unrestorable backup.

- [#2817](https://github.com/reddb-io/reddb/pull/2817) [`e372d66`](https://github.com/reddb-io/reddb/commit/e372d66bbeae4dc2bb89dfeeaf242ff660c0f8b7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve the local authoritative database when a primary/replica or cluster node acquires a writer lease. A backend used for ownership fencing no longer activates serverless snapshot hydration or replaces a promoted replica with an older remote snapshot. Embedded and serverless snapshot publication keep their existing behavior.

  Keep replica checkpoints local, and upload native writer checkpoints through a consistent copy made with the pager's existing file handle. This preserves manual checkpoint backups without reopening a live locked database file on Windows.

- [#2819](https://github.com/reddb-io/reddb/pull/2819) [`084ba67`](https://github.com/reddb-io/reddb/commit/084ba679f6cb0134e1636e7693b2a147372c6344) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Transfer native replica snapshots through a consistent checkpoint copy made with the pager's owned file handle. Keep the image and its logical cursor under the same publication fence. This avoids Windows file-lock failures and prevents a fresh replica from silently falling back to WAL replay with a second replication identity when its snapshot cannot be read.

- [#2818](https://github.com/reddb-io/reddb/pull/2818) [`3531f25`](https://github.com/reddb-io/reddb/commit/3531f25e6e9f1c7ccd596d8b12385919f283a196) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Continue logical replication after promotion without reusing an already applied LSN. Restore the published and allocated log frontiers from the local applied position and durable promotion history, even when the former replica has no primary WAL spool.

  Keep replication slots and WAL retention on the promoted timeline across cold restarts. Preserve ancestor slots within the shared history, invalidate divergent acknowledgements, and reject slot histories unrelated to the current branch.

  Retire the promoted node's former upstream slot before publishing its new timeline, so it cannot retain WAL indefinitely as a consumer of itself. Other replicas keep their retention positions.

- [#2821](https://github.com/reddb-io/reddb/pull/2821) [`a09ffc0`](https://github.com/reddb-io/reddb/commit/a09ffc01d0375f6f0e16856ce8b3ef1ab1f46991) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Recover a replica that rejoins below a promoted timeline's fork through one bounded basebackup and reopen. Preserve the target replica identity, retire the replaced native WAL, and require a durable snapshot proof before repairing an invalidated replication slot so forged or stale cursors cannot release retained WAL.

- [#2816](https://github.com/reddb-io/reddb/pull/2816) [`1a2c4ac`](https://github.com/reddb-io/reddb/commit/1a2c4ac55150641392f1692237ccbd7627f7addb) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Serialize logical-WAL retention with durable appends and indexed replica reads. Prevent a concurrent rewrite from losing acknowledged records, invalidating seek offsets, or allowing an oldest-record lookup to truncate a live append.

- [#2829](https://github.com/reddb-io/reddb/pull/2829) [`59f2bee`](https://github.com/reddb-io/reddb/commit/59f2beed86c6b7e54f1449b48377f9d754cd06a6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Report an explicit unsupported-operation error when physical persisted-index verification is
  requested for resident serverless indexes.

- [#2830](https://github.com/reddb-io/reddb/pull/2830) [`8000c2f`](https://github.com/reddb-io/reddb/commit/8000c2fcc579bd08b0c0a5942090c6cbcb2d0d0a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Return vector.turbo WAL and extent I/O failures instead of acknowledging them, while preserving
  the authoritative vector entity for immediate access and cold rebuild.

## 1.34.1

### Patch Changes

- [#2814](https://github.com/reddb-io/reddb/pull/2814) [`767b13d`](https://github.com/reddb-io/reddb/commit/767b13db81c84af8d7a5cb33b0f074cb1f981d03) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Raise the measured release-container budget from 64 MiB to 65 MiB after the v1.34.0 image reached 64.08 MiB, while keeping the static binary limit unchanged.

## 1.34.0

### Minor Changes

- [#2809](https://github.com/reddb-io/reddb/pull/2809) [`af9e669`](https://github.com/reddb-io/reddb/commit/af9e6695d04efbb3e803b6555fc487bd8a0f9c58) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Publish `reddb-io-mcu` as an experimental embedded integration package built on the canonical SQL/RQL executor, pager, record codecs, and `.rdb` format. Qualify bounded flash and restart behavior for the Arduino Nano ESP32 profile in an instruction-set emulator, keep the Pico 2 result scoped to the host flash model, and verify native `TEMPERATURE` data can move from the MCU writer to the canonical server without conversion.

- [#2806](https://github.com/reddb-io/reddb/pull/2806) [`20e1f7d`](https://github.com/reddb-io/reddb/commit/20e1f7d07e824a2503cff04273289d015452f97d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add the native `TEMPERATURE` type across SQL/RQL, storage codecs, comparison, JSON, and wire compatibility. Introduce required-capability bits in paged `.rdb` superblocks so readers reject unsupported codecs before scanning data, while preserving resident and disk-resident formats through restart, result caching, and offline compaction.

- [#2804](https://github.com/reddb-io/reddb/pull/2804) [`db45cfc`](https://github.com/reddb-io/reddb/commit/db45cfc77ac7bb5007b984340b01c1bd7d0d1232) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add an explicit runtime integrity check for persisted HASH and BTREE indexes, comparing checkpoint postings with authoritative rows to detect missing entries even when page checksums remain valid. Qualify checksum-damaged index recovery and logical index rebuilds across MVCC updates, deletes, checkpoints and cold reopens.

### Patch Changes

- [#2807](https://github.com/reddb-io/reddb/pull/2807) [`c9c1052`](https://github.com/reddb-io/reddb/commit/c9c105285561b53d84e10afc6eecc0e628d93177) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Normalize keys stored inside `red.config` by removing redundant `red.` prefixes, migrate existing databases and logical dumps without losing winning history, and reject new prefixed writes across SQL, HTTP, storage, and bulk/versioned paths.

- [#2803](https://github.com/reddb-io/reddb/pull/2803) [`2a608d2`](https://github.com/reddb-io/reddb/commit/2a608d221b14f274b75c753aa976888812dc0e05) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve correct BTREE range reads after a crash during checkpoint publication when WAL recovery retires a row still referenced by the previous index generation.

- [#2810](https://github.com/reddb-io/reddb/pull/2810) [`319a990`](https://github.com/reddb-io/reddb/commit/319a990f7cd1c25af08df8671875285a118d6374) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reject new mutations and checkpoint retries after a page writeback failure until the database is reopened. Recovery uses the existing WAL and double-write buffer so a partial page or catalog write cannot leave later successful mutations queued behind an unpublishable checkpoint.

- [#2805](https://github.com/reddb-io/reddb/pull/2805) [`48e5a55`](https://github.com/reddb-io/reddb/commit/48e5a5574e3b28046982a7aee9187472e2966548) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fence a WAL writer after a failed write or synchronous durability barrier, including disk exhaustion after a partial batch. Prevent retries and destructor flushes from corrupting WAL framing or publishing rejected buffered transactions. Stop the failed group-commit worker and require reopening for recovery before accepting further writes.

  Roll back resident rows from failed single and bulk insert WAL publications so scans do not expose rejected inserts while the database remains open.

- [#2800](https://github.com/reddb-io/reddb/pull/2800) [`8966574`](https://github.com/reddb-io/reddb/commit/8966574b708c3fa2609f62459bfb08ab964fafca) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fence serverless snapshot publication with immutable payloads and a conditional canonical head claimed by each writer lease. Hydrate the exact observed snapshot before serving, prevent stale uploads from replacing a successor's state, and publish flush/checkpoint/shutdown through the same fence. Operational serverless boots isolate their local cache from previous WAL tails.

  Drain all writers before upgrading a shared database: older binaries do not understand the canonical head. This change protects snapshot publication; remote WAL durability before acknowledging writes remains separate work.

- [#2799](https://github.com/reddb-io/reddb/pull/2799) [`3abf38b`](https://github.com/reddb-io/reddb/commit/3abf38b17d52232880d8fbc123b68393509ca157) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fence explicit runtime flushes with the serverless writer lease so a losing instance cannot overwrite the active writer's remote database snapshot.

- [#2812](https://github.com/reddb-io/reddb/pull/2812) [`6d6cd80`](https://github.com/reddb-io/reddb/commit/6d6cd809e35fbc7a57eeb5d721639476ab1f72c7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reject checksummed pages whose embedded identity differs from the requested address or whose LSN cannot be proven by the completed checkpoint or the attached durable WAL. This prevents a misdirected collection page from being served as another table's rows. Complete double-write recovery can still restore a trusted current image before reads begin.

## 1.33.5

### Patch Changes

- [#2795](https://github.com/reddb-io/reddb/pull/2795) [`f82ac20`](https://github.com/reddb-io/reddb/commit/f82ac208f409779eb34bc6c3005e187cfab7a4f4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Use canonical `red.*` names for runtime-owned collections and new CLI dumps while continuing to accept legacy collection names during migration, WAL recovery, authorization, and restore.

- [#2794](https://github.com/reddb-io/reddb/pull/2794) [`437dd32`](https://github.com/reddb-io/reddb/commit/437dd3229903b9191612dcdc4f8835f7a43a8443) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Canonicalize legacy internal collection aliases before IAM policy matching and system-schema DDL protection, preventing `red_*` aliases from bypassing `red.*` prefix rules.

- [#2793](https://github.com/reddb-io/reddb/pull/2793) [`802996c`](https://github.com/reddb-io/reddb/commit/802996c21f1569dc28cb7a37659e0879c10d7841) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Prevent stale or reclaimed secondary-index postings from hiding live MVCC rows after restart, and publish the runtime index registry under its canonical `red.index.registry` name.

## 1.33.4

### Patch Changes

- [#2791](https://github.com/reddb-io/reddb/pull/2791) [`09aa50f`](https://github.com/reddb-io/reddb/commit/09aa50f299f6fff5d02d892262497de2909b3cad) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Rebuild paged HASH and BTREE artifacts as current-state indexes so MVCC updates and deletes remain discoverable after checkpoint and cold reopen, and store runtime index metadata under the canonical `red.index.registry` control collection.

## 1.33.3

### Patch Changes

- [#2785](https://github.com/reddb-io/reddb/pull/2785) [`9fb0855`](https://github.com/reddb-io/reddb/commit/9fb0855b27ee3bee790ccc3f8b307744a620b12d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve disk-resident queue and secondary-index roots across result-cache format upgrades,
  defer embedded L2 result-cache publication off the request path, and strengthen checkpoint,
  retention, indexed-query, aggregation, startup-I/O, and memory-stat regressions.

## 1.33.2

### Patch Changes

- [#2778](https://github.com/reddb-io/reddb/pull/2778) [`19a02b3`](https://github.com/reddb-io/reddb/commit/19a02b33a2dd57e0ab703e3f56237a6c5a7d4a75) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Stabilize RedWire query-summary bytes, include the auditable ASK planner trace
  and final-query fields in typed gRPC replies, and make primary-replica WAL
  publication idempotent when replaying a committed transaction outbox.

  Bound HASH and index-intersection candidate memory, recover torn WAL tails before
  new appends, preserve the first user entity ID when the durable result-cache epoch
  is created, and keep non-read statements from initializing the result-cache format.
  Promote resident cache files to the disk-resident cache format before checkpoint
  publication so cold reopens retain queue and secondary-index roots instead of
  rebuilding and growing them on every boot. Harden embedded WAL replay and
  transactional reservation regression coverage.

## 1.33.1

### Patch Changes

- [#2782](https://github.com/reddb-io/reddb/pull/2782) [`0b0a6a0`](https://github.com/reddb-io/reddb/commit/0b0a6a0e56d73e806282f67ecdd6d4766202cd02) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Prevent durable Blob Cache publication, result-cache promotion, and database
  write invalidation from deadlocking under concurrent traffic.

## 1.33.0

### Minor Changes

- [#2768](https://github.com/reddb-io/reddb/pull/2768) [`14b9ccf`](https://github.com/reddb-io/reddb/commit/14b9ccf3c5a67eeca281679c9e24bc19e313cdde) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Unify the runtime SQL result cache on the native Blob Cache L1/L2 engine with
  durable recovery, collection-scoped invalidation, protocol-independent query
  routing, and downgrade fencing for persisted cache epochs.

## 1.32.1

### Patch Changes

- [#2779](https://github.com/reddb-io/reddb/pull/2779) [`db363d4`](https://github.com/reddb-io/reddb/commit/db363d448d82191509085c690fc8a7ce01ffc5f3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow offline compaction to discard page-aligned physical allocation beyond the
  committed database high-water mark while still rejecting truncated or partial
  pages.

## 1.32.0

### Minor Changes

- [#2776](https://github.com/reddb-io/reddb/pull/2776) [`27db3a4`](https://github.com/reddb-io/reddb/commit/27db3a47d38737add018f33be10bf9d0373f5b95) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add transactional replication, byte-bounded binary WAL streaming, serverless
  lease-expiry enforcement, and embedded writer identity fencing, with automated
  crash/restart recovery coverage.

## 1.31.0

### Minor Changes

- [#2762](https://github.com/reddb-io/reddb/pull/2762) [`11f9a0c`](https://github.com/reddb-io/reddb/commit/11f9a0c63e3085c8276135aa1c1d9ac3b0fa37d6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add production L1/L2 cache APIs with single-file persistence and bounded automatic TTL reclamation.

## 1.30.1

### Patch Changes

- [#2763](https://github.com/reddb-io/reddb/pull/2763) [`1b45427`](https://github.com/reddb-io/reddb/commit/1b45427fd10c0bdd82b6097ebd3a54ebf295507b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix topology discovery and read-replica routing across the language drivers, preserving credentials, transaction pinning, query deadlines, and protection against replaying ambiguous writes.

## 1.30.0

### Minor Changes

- Add the scoped ASK tool harness and ACP v1/v2 session support.

## 1.29.3

### Patch Changes

- [#2753](https://github.com/reddb-io/reddb/pull/2753) [`c3ce3f4`](https://github.com/reddb-io/reddb/commit/c3ce3f4ca73e01d7113b3cde0549d2e482881112) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep individual-TTL cleanup responsive after a disk-resident restart by
  limiting each cold maintenance tick to 32 row materializations. Resident
  workloads retain the 1,000-row batch, expired rows remain immediately hidden,
  and later ticks continue physical reclamation without blocking foreground
  queries behind a multi-second cold delete batch.

## 1.29.2

### Patch Changes

- [#2750](https://github.com/reddb-io/reddb/pull/2750) [`444e9d2`](https://github.com/reddb-io/reddb/commit/444e9d2effdcafa54149f8cfcfe236898e20a962) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Hide rows past their `WITH TTL` or `WITH EXPIRES AT` deadline immediately on
  primary reads while the bounded background sweeper reclaims them physically.
  Apply the same visibility rule to ordinary scans, point reads, grouped
  aggregates and paged `COUNT(*)` without slowing collections that have no TTL
  metadata. Storage and WAL formats are unchanged.

## 1.29.1

### Patch Changes

- Automate bounded per-record TTL reclamation and compound index seeks. Paged databases checkpointed by 1.29.1 use resume trailer v6; 1.29.1 reads older trailers, but older binaries cannot reopen files after the new trailer is published.

## 1.29.0

### Minor Changes

- [#2740](https://github.com/reddb-io/reddb/pull/2740) [`2b79ed5`](https://github.com/reddb-io/reddb/commit/2b79ed5087119e20875b3f3082d50868019fdd97) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Qualify RedDB's four deployment-mode contract across the official language
  facades. Add the versioned shared ABI for embedded single-file databases,
  explicit primary/replica read routing, and term-fenced manual promotion with
  post-promotion writes and stale-primary rejection. The promotion response adds
  the backward-compatible `term` field; storage and WAL formats are unchanged.

### Patch Changes

- [#2734](https://github.com/reddb-io/reddb/pull/2734) [`fe2856d`](https://github.com/reddb-io/reddb/commit/fe2856d247b446e98cf344f5b270b614cd510a7b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Group concurrent queue READ reservations and ACKs into durable WAL publications on the native paginated store. Validate ownership under the publication fence, preserve per-request ACK errors, and retain the lifecycle path for explicit transactions, ordered keys, expiry and exhausted attempts. Existing `.rdb` and WAL formats are unchanged.

- [#2731](https://github.com/reddb-io/reddb/pull/2731) [`cfc3445`](https://github.com/reddb-io/reddb/commit/cfc34458df09b32176c68fcd37229d63fcd6c5b4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Batch unkeyed queue delivery reservations and attempt counters, and add bounded multi-message ACK with one durable autocommit publication. Preserve ordered-key, retry, FANOUT and explicit-transaction behavior, with failure rollback, recovery and cold-boot coverage. Verify queue/table relevance joins without consuming messages.

- [#2732](https://github.com/reddb-io/reddb/pull/2732) [`dcf7510`](https://github.com/reddb-io/reddb/commit/dcf7510babf5cd9b33e0aeaa1864d26e315b9348) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Read queue lifecycle policy through its existing metadata index instead of scanning the full catalog on delivery and ACK. Avoid duplicate configuration reads in batch ACK. Keep ALTER changes visible and fix disk-backed FANOUT, delivery deadline and DLQ policy falling back to defaults after reopen.

## 1.28.28

### Patch Changes

- [#2729](https://github.com/reddb-io/reddb/pull/2729) Group concurrent native KV writes and plain queue publications into durable WAL batches. Publish delivery state and attempt counts together, and retire ACK state atomically. Preserve failure rollback, checkpoint ordering, retry behavior and cold-boot recovery; include cold backing rows in queue projections and propagate read-budget failures. No storage format changes or new metadata sidecars.

- [#2727](https://github.com/reddb-io/reddb/pull/2727) Batch native paged KV writes and preserve cold metadata, with recovery coverage and end-to-end Redis, RabbitMQ and Kafka comparisons. See the [performance report](https://github.com/reddb-io/reddb/blob/a125f50845650ce0dd3e9c05cf9833da17a5a037/docs/legacy/perf/grouped-publication-2026-11-07.md) for measured gains, remaining bottlenecks and durability-contract differences.

- [#2726](https://github.com/reddb-io/reddb/pull/2726) [`8fc8a1e`](https://github.com/reddb-io/reddb/commit/8fc8a1e29f62ba5342f929fa3bcef811e1228f94) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Index queue producer deduplication and expiry inside the database, bound indexed expiry cleanup, and check queue capacity without loading persisted payloads. Preserve source validation for legacy indices and visibility policies. Allow ordinary hot blob-cache hits under shared shard locks and prepare compressed writes before exclusive publication, preserving version and invalidation checks.

  Read disk-only queue message payloads and retry limits after bounded cold boot, preserving delivery and ACK recovery.

  Publish the visibility/count index alongside the first checkpoint of a new or empty collection. Keep historical backfills incremental, make the index immediately available to GC, and reuse it during cold append checkpoints instead of rereading the old payloads.

- [#2725](https://github.com/reddb-io/reddb/pull/2725) [`d4923c6`](https://github.com/reddb-io/reddb/commit/d4923c6896464521272d748f501b647d7a35a104) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow old native catalogs without resume counters to reopen when a legacy system collection has a zero-root canonical alias. Preserve the populated tree and its records; continue rejecting two populated roots. Cover cold reopen and checkpoint recovery.

## 1.28.27

### Patch Changes

- [#2723](https://github.com/reddb-io/reddb/pull/2723) [`f5938de`](https://github.com/reddb-io/reddb/commit/f5938de2ebc0fc35c775cac75fef8ff8582beeb0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Restore durable database forks with each fork's data and lifecycle metadata stored in its own `.rdb` and WAL. Recover create, drop, detach, and promotion operations across crashes and cold boots, validate file ownership before deletion, and reject busy fork files without blocking. Audit logs remain separate.

  Fork creation copies the current committed checkpoint; historical `AT LSN` branching is not supported. Promotion returns the replacement database path and requires reopening the server on that path.

## 1.28.26

### Patch Changes

- [#2711](https://github.com/reddb-io/reddb/pull/2711) [`50ca925`](https://github.com/reddb-io/reddb/commit/50ca925f283e5d54b3586d3521891e3e8ebdeeb7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce embedded cold-start I/O by reusing the validated snapshot and publishing boot-time system configuration in one WAL batch.

- [#2710](https://github.com/reddb-io/reddb/pull/2710) [`ebc6588`](https://github.com/reddb-io/reddb/commit/ebc6588ecdde8b7793a2bb3621f4ebb83369cbe3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow read-only opens of native paged databases, including WAL and interrupted-checkpoint recovery into a private memory view, without rewriting database or recovery files. Enforce shared-reader locking and retain paged indexes in bounded residency mode.

- [#2718](https://github.com/reddb-io/reddb/pull/2718) [`2dc0e53`](https://github.com/reddb-io/reddb/commit/2dc0e5397bf748549f0987d4a3a45a676978fe2a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix routed B-tree bulk inserts and PostgreSQL binary text parameters, refuse unsafe legacy pager migrations without changing source files, and authenticate replica bootstrap, WAL, and acknowledgement requests while preserving explicit no-auth deployments.

- [#2708](https://github.com/reddb-io/reddb/pull/2708) [`d11d984`](https://github.com/reddb-io/reddb/commit/d11d9843ee9b73f404d8b11451f10f7b561e51a6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up vector.turbo snapshot checksums and index reconstruction, and correctly refresh changed vector codes during recovery.

## 1.28.25

### Patch Changes

- [#2702](https://github.com/reddb-io/reddb/pull/2702) [`1b8c4d0`](https://github.com/reddb-io/reddb/commit/1b8c4d07527a2726a785cb0b6f2b10c43fb2dd2c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve snapshot-visible rows during secondary-index publication and logical replay. Persist replayed version changes in WAL, retain table-delete tombstones, and update indexes before advancing the replica frontier. Keep embedded read-only opens and legacy snapshots unchanged, detect Windows memory, and preserve client projection and cancellation contracts. Interrupted RedWire connections must be reopened without automatically retrying writes; unsupported read-only native paged recovery now fails before writing.

- [#2709](https://github.com/reddb-io/reddb/pull/2709) [`c023b67`](https://github.com/reddb-io/reddb/commit/c023b67b925f5c8f30196078c04e321d34654d22) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Read materialized-view definitions from disk-backed collections during boot, replacement and deletion. Decode both named and schema-backed rows, propagate storage scan failures, and prevent descriptor accumulation across cold restarts.

- [#2707](https://github.com/reddb-io/reddb/pull/2707) [`08ecd91`](https://github.com/reddb-io/reddb/commit/08ecd914e75f0c344affa95c09f43946f3d4698f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reconcile duplicate runtime metadata during explicit canonical-config WAL recovery. Preserve missing index and view definitions, verify equivalent queue-group identities, keep canonical planner observations, and reject conflicting definitions, delivery state, references and overlapping metadata WAL.

- [#2705](https://github.com/reddb-io/reddb/pull/2705) [`ce38731`](https://github.com/reddb-io/reddb/commit/ce387314a3112b95feec72bea897950cd8359e9c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Recover a canonical system-config copy when its pending WAL only targets proved boot-derived legacy metadata. Preserve all other transactions, original WAL framing and consumed identities; reject unknown deletes and user configuration changes.

## 1.28.24

### Patch Changes

- [#2703](https://github.com/reddb-io/reddb/pull/2703) [`0181217`](https://github.com/reddb-io/reddb/commit/0181217b2c856bc3140d7438b51064f866ca8438) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow explicit recovery of pending WAL on an isolated copy while retaining the canonical system configuration. Reject WAL actions and cross-references targeting the divergent legacy identity instead of silently redirecting them.

## 1.28.23

### Patch Changes

- [#2700](https://github.com/reddb-io/reddb/pull/2700) [`d2a71da`](https://github.com/reddb-io/reddb/commit/d2a71da5655d58fe819cb098b951945b510d545f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Recover a closed store with pending WAL without dropping its verified active or rotated audit logs, preserving byte parity and hash-chain continuity in the published copy.

- [#2694](https://github.com/reddb-io/reddb/pull/2694) [`2e92525`](https://github.com/reddb-io/reddb/commit/2e92525373fe8bc08d73de82f206a4d7eb2b1457) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve probabilistic and vector WAL records across internal checkpoints until their runtime state is durable, and recover supported multimodel WAL on an isolated verified copy.

## 1.28.22

### Patch Changes

- [#2697](https://github.com/reddb-io/reddb/pull/2697) [`4ae7e01`](https://github.com/reddb-io/reddb/commit/4ae7e01acd86babb481c755a0647f76d88327b4d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Restore snapshots containing an empty system collection alias alongside its populated predecessor, preserving all records while continuing to reject collisions between populated aliases.

## 1.28.21

### Patch Changes

- [#2695](https://github.com/reddb-io/reddb/pull/2695) [`7971bac`](https://github.com/reddb-io/reddb/commit/7971baca120cc93d97d26b72352785c6a87d2de0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add an explicit offline compaction repair that retires a divergent legacy `red_config` collection while preserving `red.config` as the canonical system configuration store, leaving the source unchanged and failing closed on ambiguous catalog shapes or cross-references.

## 1.28.20

### Patch Changes

- [#2691](https://github.com/reddb-io/reddb/pull/2691) [`5c24dc9`](https://github.com/reddb-io/reddb/commit/5c24dc9e3eba92a551b310d4bf455feafc700e76) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reconcile legacy and canonical system collection aliases when they share the same physical data and index roots but carry different resume counters, preserving the roots, recounting the shared tree, and retaining conservative identity high-water marks.

## 1.28.19

### Patch Changes

- [#2689](https://github.com/reddb-io/reddb/pull/2689) [`7a94140`](https://github.com/reddb-io/reddb/commit/7a94140eec3f640a5a13dfb8beb47a3d7c875de4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reconcile populated legacy and canonical system collection names only when their complete physical state is identical, preserving shared data and index roots while continuing to fail closed on divergent collections.

## 1.28.18

### Patch Changes

- [#2687](https://github.com/reddb-io/reddb/pull/2687) [`b3d2025`](https://github.com/reddb-io/reddb/commit/b3d202592a874c2aa06dbca3262c87c0a33da8b9) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Rebuild a missing physical metadata sidecar for legacy paged stores after an in-place catalogue migration while preserving native collection roots and failing closed on partial summary publications.

## 1.28.17

### Patch Changes

- [#2685](https://github.com/reddb-io/reddb/pull/2685) [`f3ed5eb`](https://github.com/reddb-io/reddb/commit/f3ed5ebb80ebe486034d137c26b623c558fd6419) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Recover catalogues containing an empty duplicate legacy system collection while preserving the populated collection and its existing data and index roots.

## 1.28.16

### Patch Changes

- [#2683](https://github.com/reddb-io/reddb/pull/2683) [`2f32b89`](https://github.com/reddb-io/reddb/commit/2f32b89cd8b0c99c885c0ac12ea01e79aeb36513) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Bound logical restores by the configured memory budget and seek exact composite BTREE prefixes containing NULL values.

## 1.28.15

### Patch Changes

- [#2679](https://github.com/reddb-io/reddb/pull/2679) [`b41962a`](https://github.com/reddb-io/reddb/commit/b41962ad17db4863a97ee20f5d17fde7531c49df) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Enforce configured authentication for native wire transports.

## 1.28.14

### Patch Changes

- [#2669](https://github.com/reddb-io/reddb/pull/2669) [`91eeaa5`](https://github.com/reddb-io/reddb/commit/91eeaa5256d405ab868f1c9ed28eba2d8987a5b0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Bound synchronous `red.collections` disk accounting and skip legacy payload inspection when projected catalog fields do not require it, preventing large collections from blocking metadata requests.

## 1.28.13

### Patch Changes

- [#2665](https://github.com/reddb-io/reddb/pull/2665) [`04d29a4`](https://github.com/reddb-io/reddb/commit/04d29a49956c41cf4ac562e95f93e2c4c92961e5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Push collection-name filters and projected fields into `red.collections` catalog snapshots so targeted introspection no longer decodes unrelated collection payloads or computes unrequested on-disk sizes.

## 1.28.12

### Patch Changes

- [#2662](https://github.com/reddb-io/reddb/pull/2662) [`768275c`](https://github.com/reddb-io/reddb/commit/768275c591b832d0333441129bd1b2d5345000a4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Serve `SHOW INDEXES` from the operational index registry so introspection no longer scans unrelated collection payloads or starves query workers on large databases.

## 1.28.11

### Patch Changes

- [#2656](https://github.com/reddb-io/reddb/pull/2656) [`9ec2441`](https://github.com/reddb-io/reddb/commit/9ec24418245e08e864b47d14dff46dcc6e707e12) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Publish disk-resident BTREE and equality roots with their index descriptor so cold startup reuses the compacted trees instead of rebuilding them and regrowing storage.

- [#2639](https://github.com/reddb-io/reddb/pull/2639) [`06bc63f`](https://github.com/reddb-io/reddb/commit/06bc63f4ac83366d487af8e2fb36ff149a04bff2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Remove retired storage scaffolding and unused direct dependencies, and expose the root gRPC client feature.

- [#2644](https://github.com/reddb-io/reddb/pull/2644) [`eab4869`](https://github.com/reddb-io/reddb/commit/eab4869f68ba8f8b7a706275532ef33a8cb75341) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Stop advertising readiness while a handler that exceeded its deadline is still occupying the blocking executor, and recover readiness automatically when that work unwinds.

## 1.28.10

### Patch Changes

- [#2637](https://github.com/reddb-io/reddb/pull/2637) [`9ecb1f0`](https://github.com/reddb-io/reddb/commit/9ecb1f06beaae33b737fe13bf2616070268570e0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix predicates on omitted nullable fields and fields added by UPDATE, including indexed scans and reopened databases.

## 1.28.9

### Patch Changes

- [#2635](https://github.com/reddb-io/reddb/pull/2635) [`6ea277c`](https://github.com/reddb-io/reddb/commit/6ea277c967ec01527c4bce7906462f9ecdff7727) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Harden tenant identity propagation, user lifecycle authorization, protocol authentication, metrics scoping, and bootstrap persistence.

## 1.28.8

### Patch Changes

- [#2633](https://github.com/reddb-io/reddb/pull/2633) [`18e0425`](https://github.com/reddb-io/reddb/commit/18e0425c782273c8b20467d25c3af412071d356a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Stop deadline-expired UPDATE and DELETE workers before durable publication so timed-out requests release CPU and memory without leaving partial mutations.

## 1.28.7

### Patch Changes

- [#2628](https://github.com/reddb-io/reddb/pull/2628) [`11c7421`](https://github.com/reddb-io/reddb/commit/11c7421ccd4c9c575e08dcacf294611aa94584bf) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Share bounded execution admission across HTTP, RedWire, PostgreSQL wire, and gRPC, expose actionable overload reasons, and enable HTTP/2 multiplexing in the supported clients.

## 1.28.6

### Patch Changes

- [#2625](https://github.com/reddb-io/reddb/pull/2625) [`029c792`](https://github.com/reddb-io/reddb/commit/029c7922cbf982f4c0531183e27b3bc985fe8123) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep recovered physical indexes queryable after reopen instead of misclassifying loaded registry entries as still building.

## 1.28.5

### Patch Changes

- [#2623](https://github.com/reddb-io/reddb/pull/2623) [`8b534f9`](https://github.com/reddb-io/reddb/commit/8b534f9ef40bf40952cfadaad997eef5d95dc2f3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Bound buffered HTTP engine execution by CPU-sized workers, queue admitted excess work FIFO, and expose execution saturation metrics.

## 1.28.4

### Patch Changes

- [#2619](https://github.com/reddb-io/reddb/pull/2619) [`89d2076`](https://github.com/reddb-io/reddb/commit/89d2076669d73acbb8bfd87b1ee36aaba0e8bcc5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow offline physical compaction on read-only OCI FSS/NFS sources while still
  excluding active writers through the database file lock.

## 1.28.3

### Patch Changes

- [#2616](https://github.com/reddb-io/reddb/pull/2616) [`f4d6f8b`](https://github.com/reddb-io/reddb/commit/f4d6f8b04a3f363045060897f92b348c95475edf) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Cancel cooperative query execution when an HTTP request deadline expires so
  blocking workers release their global and per-principal capacity permits.

## 1.28.2

### Patch Changes

- [#2614](https://github.com/reddb-io/reddb/pull/2614) [`4657304`](https://github.com/reddb-io/reddb/commit/4657304941f60a45a49feecc9b89bffb9d840b02) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Use both engine workers on two-core instances so one blocked query cannot
  serialize every database request and exhaust the HTTP admission limit.

## 1.28.1

### Patch Changes

- [#2611](https://github.com/reddb-io/reddb/pull/2611) [`9f46fe9`](https://github.com/reddb-io/reddb/commit/9f46fe9b820f68770b79815a794ac1bc1e2f056b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep health, liveness, readiness, and startup probes responsive when normal
  HTTP query capacity is saturated by giving the exact GET probe routes a small,
  independently bounded admission reserve.

## 1.28.0

### Minor Changes

- [#2609](https://github.com/reddb-io/reddb/pull/2609) [`8e295e2`](https://github.com/reddb-io/reddb/commit/8e295e2dbd54fe2a9177a1d7d907510c9436467b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add a private local workspace service to the RedDB binary, backed by the shared native/WASM Vault and transaction engine. Local hosts can atomically save connection metadata and encrypted credentials, retain metadata access while locked, and use OS-keychain opening credentials without exposing the private database as a user query target.

## 1.27.13

### Patch Changes

- [#2607](https://github.com/reddb-io/reddb/pull/2607) [`65bbcef`](https://github.com/reddb-io/reddb/commit/65bbcef282681ecb7659855c73ad220913ad7d8f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Harden TLS connection handling, credential redaction, tenant isolation, and
  row-level authorization across HTTP, gRPC, RedWire, and KV operations.

## 1.27.12

### Patch Changes

- [#2602](https://github.com/reddb-io/reddb/pull/2602) [`5e1c499`](https://github.com/reddb-io/reddb/commit/5e1c4990c118dc2bc02a3a392c7bdb6bd671d8a5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep cold collection drops bounded to their native registry and targeted
  physical metadata publication. Avoid fingerprinting append-heavy internal
  collection history before acknowledging the drop, and preserve the committed
  absence plus unrelated collections across restart.

## 1.27.11

### Patch Changes

- [#2598](https://github.com/reddb-io/reddb/pull/2598) [`1f48afe`](https://github.com/reddb-io/reddb/commit/1f48afe5d918f64a2cfd3e58c7f4227ba758febf) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Read native collection pages from the merged disk and resident view. Preserve
  physical ID order, row schemas and exact counts, skip earlier encoded payloads
  without decoding them, and propagate cold-read or page-budget failures instead
  of returning a successful empty collection.

  Preserve recovery column order and the native shape of live rows. Retain the
  durable index inventory for cold collections instead of inventing indexes from
  an empty resident view. Keep full and savepoint rollback versions protected
  from MVCC reclamation until their secondary-index undo completes.

- [#2600](https://github.com/reddb-io/reddb/pull/2600) [`29c61d7`](https://github.com/reddb-io/reddb/commit/29c61d703cad80b95a048e20a5a9829a087c18a1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Resolve typed runtime configuration and persisted ranking configuration through
  the shared disk-and-resident configuration reader. Preserve operator settings
  when checkpointed configuration leaves RAM, and prevent bootstrap defaults or
  mounted overlays from replacing persisted keys. Keep persisted queue consumer
  groups readable after the same checkpoint.

## 1.27.10

## 1.27.9

### Patch Changes

- Update the transitive build dependency `pulldown-cmark` to 0.13.6 in every Rust lockfile to address RUSTSEC-2026-0433.

- [#2593](https://github.com/reddb-io/reddb/pull/2593) [`53097e7`](https://github.com/reddb-io/reddb/commit/53097e749cb5ba55ce0270399ac12bb604fc10d8) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix inconsistent support for dotted collection names across creation, CRUD, joins, indexes, keyed commands, queues, search, and catalog selectors. Bare paths, separately quoted segments, and whole quoted collection names address the same collection. Keep the red system namespace reserved and preserve existing column and KV key syntax. Storage and wire formats are unchanged.

## 1.27.8

### Patch Changes

- [#2573](https://github.com/reddb-io/reddb/pull/2573) [`995dcaf`](https://github.com/reddb-io/reddb/commit/995dcaf1c52637a29d99369bda5439363acea2d1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Hash checkpoint metadata without materializing payload-sized strings, preserving the existing root values. Prevent legacy paged metadata reconciliation from resurrecting dropped collections' derived index descriptors, and reclaim historical descriptors only when roots, contracts and removal history confirm the drop. Preserve unrelated orphan and global descriptors for diagnosis.

## 1.27.7

### Patch Changes

- [#2571](https://github.com/reddb-io/reddb/pull/2571) [`bc8f58e`](https://github.com/reddb-io/reddb/commit/bc8f58e83befc09264f3968b5facccc3532d9e6e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Avoid cloning already published append-only payloads during checkpoints. Preserve physical row order while materializing only new segment rows, reducing temporary memory and work under the publication fence.

## 1.27.6

### Patch Changes

- [#2568](https://github.com/reddb-io/reddb/pull/2568) [`3b50082`](https://github.com/reddb-io/reddb/commit/3b50082df513cfeadfe16ddda96c4c05d60d4e2a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Avoid profiling unrelated collections and materializing WAL payloads when querying memory-budget statistics. Preserve typed batch-mutation errors so duplicate values in standalone UNIQUE indexes return a client error instead of HTTP 500.

## 1.27.5

### Patch Changes

- [#2565](https://github.com/reddb-io/reddb/pull/2565) [`4327451`](https://github.com/reddb-io/reddb/commit/43274516be98a164f0245b8b457bde6b1b046e05) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix concurrent page-cache slot publication so repeated inserts cannot retain unindexed page images beyond cache capacity. Revalidate slot identity for reads, pins and dirty-state updates, and recheck pins and dirty images when an eviction takes ownership of its writeback page.

  Publish pager writes and their dirty state atomically. Completing a concurrent disk read now retains any newer cached image instead of overwriting it, including encrypted-page reads and writes, allocations and free-list trunk publication.

## 1.27.4

### Patch Changes

- [#2561](https://github.com/reddb-io/reddb/pull/2561) [`014da01`](https://github.com/reddb-io/reddb/commit/014da01ea9a30213bb22ffcd7cb409a1860ec06a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Restore stable publication on supported macOS runners. The macOS 14 retirement brownout cancelled the 1.27.3 release before binary, container and npm publication; the next patch includes its query allocation and worker panic fixes.

## 1.27.3

### Patch Changes

- [#2559](https://github.com/reddb-io/reddb/pull/2559) [`23b2167`](https://github.com/reddb-io/reddb/commit/23b216758564b47143c22df9172d99d60cd57275) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Filter and project parallel table scans from borrowed entities instead of cloning full matching rows before materialization. This avoids copying unselected binary payloads while preserving snapshot visibility, segment pruning, and scan ordering. Worker panics now propagate instead of returning an apparently successful partial scan.

## 1.27.2

### Patch Changes

- [#2557](https://github.com/reddb-io/reddb/pull/2557) [`bfcc29f`](https://github.com/reddb-io/reddb/commit/bfcc29ffc02157b9e6bb6b5b7905ce082848c3bd) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep automatically derived ASK seeds within the nonnegative signed 32-bit range accepted by OpenAI-compatible providers such as Gemini through OpenRouter. Preserve deterministic derivation, audit/payload agreement, provider capability gating and explicit user seed overrides.

## 1.27.1

### Patch Changes

- [#2556](https://github.com/reddb-io/reddb/pull/2556) [`764c7cb`](https://github.com/reddb-io/reddb/commit/764c7cb8b9f7ba0d3de81a9f4af5dcbf1d491d85) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse the checked native artifact directory within each catalog index reconciliation instead of rereading it for every index. Preserve fresh observations and decoding-error fallbacks between calls.

- [#2552](https://github.com/reddb-io/reddb/pull/2552) [`7afd2ce`](https://github.com/reddb-io/reddb/commit/7afd2ce6cac0dadd0efc65940b8ccc3edee02ec6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Detect the memory limit of the current cgroup and its ancestors when RedDB runs in a nested Linux service, instead of incorrectly sizing memory pools from host RAM. Keep explicit configuration precedence and namespaced container detection unchanged.

  Preserve unconsumed free pages across crashes when normal writes reuse a persisted freelist outside a checkpoint ownership epoch. Keep the untouched IDs on disk instead of detaching a whole trunk into volatile memory; checkpoint/replay epochs retain journaled batch allocation.

- [#2555](https://github.com/reddb-io/reddb/pull/2555) [`d8c79e8`](https://github.com/reddb-io/reddb/commit/d8c79e8d1ef3acdd3f4c3f0c638741c2dca80de5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse unchanged collection trees during committed WAL recovery and project sparse table-row changes using bounded exact WAL images. Keep full validation when proof is unavailable and retain the existing durable page-ownership, undo and catalog-publication ordering.

## 1.27.0

### Dependency corrections

- Update the protobuf code-generation Markdown parser to pulldown-cmark 0.13.5 for RUSTSEC-2026-0414; refresh the standalone fuzz dependency graph and audit every lockfile.

### Minor Changes

- [#2546](https://github.com/reddb-io/reddb/pull/2546) [`0404a6f`](https://github.com/reddb-io/reddb/commit/0404a6f61893086cd806eda5c802c07bdf02065f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Bound recovery, catalog statistics and optional search-artifact memory; preserve recovered document, PATCH and KV fields; and recover sparse structural checkpoints without copying entire collection trees. Add repeated crash, page reuse, storage plateau and memory regressions across native and browser engines.

  Upgrade readers before opening databases written by this release. Paged format `0x0001_0003` requires checkpoint before-image recovery, and embedded collection contracts use logical WAL action tag 7. Older readers reject these contracts. Preserve a consistent full pre-upgrade backup, including WAL and metadata; downgrading requires restoring that backup. Qualify mixed-version replication before rolling out to replicas.

## 1.26.8

### Patch Changes

- [#2494](https://github.com/reddb-io/reddb/pull/2494) [`dc34e1c`](https://github.com/reddb-io/reddb/commit/dc34e1c6b9390863ec2d9e9a3567398235bf6c42) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Terminate shrinking native index blob chains at their new boundary and reclaim detached or removed artifact pages through the durable delayed-free ledger. Continue native metadata publication when an existing paged database reopens under default embedded options. Preserve exact artifact bytes across checkpoints and restart, reuse reclaimed pages during repeated index churn, and avoid counting free IDs twice when consuming allocator trunks.

## 1.26.7

### Patch Changes

- [#2483](https://github.com/reddb-io/reddb/pull/2483) [`ca8c6c8`](https://github.com/reddb-io/reddb/commit/ca8c6c8435877cd5b83cbb996b1593e036783eae) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce checkpoint write amplification by clearing the double-write recovery zone once after all frames in a protected batch. Every frame retains its staging and home-page durability barriers; interrupted frame replacement remains recoverable without changing the file format.

## 1.26.6

### Patch Changes

- [#2480](https://github.com/reddb-io/reddb/pull/2480) [`9ad8c3b`](https://github.com/reddb-io/reddb/commit/9ad8c3b8d5cdca1975058033e5248dcdb166cd41) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep checkpoints incremental after repeated updates and garbage collection of a bounded set of row versions. Retain the latest mutation revision per physical ID, account for bounded tracking memory, and preserve full validation when an evicted ID makes an older checkpoint proof incomplete.

- [#2482](https://github.com/reddb-io/reddb/pull/2482) [`0e1e842`](https://github.com/reddb-io/reddb/commit/0e1e8422303954c471c88d8239571b8016ec5cd3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Use the AWS-LC backend for JWT signing and validation, removing the crypto-bigint dependency affected by RUSTSEC-2026-0387 while preserving the existing token API and validation policy.

- [#2482](https://github.com/reddb-io/reddb/pull/2482) [`0e1e842`](https://github.com/reddb-io/reddb/commit/0e1e8422303954c471c88d8239571b8016ec5cd3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow logical dumps of ordinary databases whose automatically declared Vault collection is empty. Continue requiring encrypted export and persistent Vault storage for populated Vault collections.

## 1.26.5

### Patch Changes

- [#2479](https://github.com/reddb-io/reddb/pull/2479) [`9047baa`](https://github.com/reddb-io/reddb/commit/9047baa6337ed3301a9c874c01cf29b170b36b83) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Return unused GNU allocator pages under Linux cgroup memory pressure during paced
  background maintenance. Freed native recovery and query buffers no longer need
  to remain resident until the container reaches its hard limit. Memory admission,
  live allocations, persistent formats and transaction durability stay unchanged.

## 1.26.4

### Patch Changes

- [#2475](https://github.com/reddb-io/reddb/pull/2475) [`fced2ab`](https://github.com/reddb-io/reddb/commit/fced2ab5149ed8e7a97ee67e1142530479bfee52) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve typed vectors and byte buffers through RedWire query normalization to avoid redundant array and base64 conversions. Fill canonical Rust vector payloads in one pre-sized region. Keep JSON transports and wire bytes unchanged, and compare the complete encoding path with canonical Rust/WASM codecs.

- [#2472](https://github.com/reddb-io/reddb/pull/2472) [`37e8c82`](https://github.com/reddb-io/reddb/commit/37e8c82310f6b4bde713be28225e6273dcf7671b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Share canonical resident collection segments, metadata and candidate indexes with the portable Rust engine, preserving native aliases and qualifying the same operations in WASM. Browser application transactions and stored-data dispatch remain pending.

- [#2473](https://github.com/reddb-io/reddb/pull/2473) [`2176fc0`](https://github.com/reddb-io/reddb/commit/2176fc0545aabac0a02222c5b6b75c0103604e9b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Share native metadata record codecs and streaming snapshot recovery with WASM, preserving existing dump versions and validating malformed metadata counts and nesting. Browser application query and transaction dispatch still require runtime integration.

## 1.26.3

### Patch Changes

- [#2467](https://github.com/reddb-io/reddb/pull/2467) [`d977a4a`](https://github.com/reddb-io/reddb/commit/d977a4a2a6955c385ac41fff3fc1b65e8d634c78) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep checkpoints incremental after small bulk inserts by tracking each inserted row and retaining its segment-assigned sequence identity in the WAL and paged tree. Existing visibility, durability, and bounded-tracking checks remain enforced.

- [#2469](https://github.com/reddb-io/reddb/pull/2469) [`7742647`](https://github.com/reddb-io/reddb/commit/774264743601231d6ab8e87b8ac2c71ef81db707) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Require Tokio 1.53.3 or newer and refresh the workspace, Python, and Node lockfiles to include the released I/O-safety fix.

## 1.26.2

### Patch Changes

- [#2462](https://github.com/reddb-io/reddb/pull/2462) [`4e6943f`](https://github.com/reddb-io/reddb/commit/4e6943f145daa6253ae8031386c499ffc10bbeec) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep incremental checkpoint mutation proofs when growing segments are sealed
  and new segments are created. Match prior segments by identity, validate new
  segments from their first revision, and retain full validation when an old
  source disappears or its mutation journal is incomplete. This avoids rebuilding
  unchanged payload history after ordinary segment lifecycle transitions.

  Preserve an existing row's sequence identity when an update moves it out of a
  sealed segment. Pending preimages then continue to match their durable image
  after MVCC normalization, without requiring an uncommitted WAL record or
  rewriting the collection. The destination allocator advances past adopted
  sequences; indexes, metadata and mutation tracking are retained.

## 1.26.1

### Patch Changes

- [#2456](https://github.com/reddb-io/reddb/pull/2456) [`a143dd6`](https://github.com/reddb-io/reddb/commit/a143dd614e19723c0c3db81a2fd405b3ea3f5fc3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Share the native query/storage/MVCC/entity/record core with WebAssembly and preserve native aliases and file bytes. RedDB Browser is distributed separately as an experimental JS/TS package with bundled Worker/WASM assets; stored-data browser queries and application transactions remain in development.

  Update ctutils to 0.4.4 in all Rust lockfiles to address RUSTSEC-2026-0385.

- [#2456](https://github.com/reddb-io/reddb/pull/2456) [`a143dd6`](https://github.com/reddb-io/reddb/commit/a143dd614e19723c0c3db81a2fd405b3ea3f5fc3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Share native pager byte I/O, superblock publication and double-write recovery with the WebAssembly core. Keep the native file mutex through protected writeback batches and propagate superblock metadata I/O errors. Persistent formats, WAL-first fences and allocation semantics remain unchanged. The Browser package is distributed separately on the experimental npm channel; storage-backed execution and application transactions remain in development.

## 1.26.0

### Minor Changes

- [#2459](https://github.com/reddb-io/reddb/pull/2459) [`85409bd`](https://github.com/reddb-io/reddb/commit/85409bdf800d522e331f45fafd50425c8ac868fd) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Standardize the container default at `/data/red/database.rdb`, keeping `/data`
  as the persistent volume. Explicit `--path` and `REDDB_DATA_PATH` overrides
  remain supported. Existing volumes using the previous default must pin
  `REDDB_DATA_PATH=/data/data.rdb` before upgrading, or migrate the complete
  native file family with all writers stopped; changing the default does not
  migrate existing data.

### Patch Changes

- [#2461](https://github.com/reddb-io/reddb/pull/2461) [`542446a`](https://github.com/reddb-io/reddb/commit/542446a7b628460984288d693a532ac7af09542c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Avoid rewriting an unchanged collection during paged checkpoints when a pending
  transaction and updates to more than 1,024 rows exhaust retained row images.
  Keep bounded references to the existing durable WAL, compare exact row bytes,
  invalidate proofs on WAL truncation, and project updates in bounded batches.
  Persistent file and WAL formats remain unchanged.

  Preserve earlier dirty-row provenance across completed physical GC batches,
  including already-absent aborted rows, so a later reclamation burst cannot
  force a whole-collection rewrite after otherwise incremental checkpoints.

## 1.25.7

### Patch Changes

- [#2457](https://github.com/reddb-io/reddb/pull/2457) [`4c386c1`](https://github.com/reddb-io/reddb/commit/4c386c1c3d473dea3d0a736d1c60891dce22f8a2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Isolate checkpoint WAL-image eviction by collection while preserving the shared memory budget. Later writes in another collection no longer force a full payload-tree rewrite when their own row or byte cache fills. Exact WAL-image validation, publication fences, and persistent formats are unchanged.

## 1.25.6

### Patch Changes

- [#2452](https://github.com/reddb-io/reddb/pull/2452) [`4ae5189`](https://github.com/reddb-io/reddb/commit/4ae5189a2e384e5ebc857e78b89c9ac904089ff8) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep accepting bounded checkpoint WAL images after cache saturation. Unrelated row or byte pressure no longer disables incremental checkpoints for later writes; evicted or oversized images retain conservative validation and existing publication fences.

## 1.25.5

### Patch Changes

- [#2450](https://github.com/reddb-io/reddb/pull/2450) [`2d97134`](https://github.com/reddb-io/reddb/commit/2d971349b64593bbe2b64bad3215568ad49cb107) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep paged checkpoints bounded when committed table updates overlap open transactions, later commits or rollbacks. Track the limited set of omitted or normalized MVCC rows instead of rescanning unchanged payload history, while preserving exact durable WAL-image checks, conservative fallback and publication ordering.

## 1.25.4

### Patch Changes

- [#2448](https://github.com/reddb-io/reddb/pull/2448) [`322bfca`](https://github.com/reddb-io/reddb/commit/322bfcad9ba9f8ff17923787fc1dd7b2078caa32) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Checkpoint small WAL-backed table updates without rereading and replacing untouched payloads. Keep bounded mutation and WAL-image proofs, conservative fallbacks and the existing publication fences. Preserve the canonical inserted row image in versioned UPDATE WAL records, and keep runtime statistics available when embedded options open a native paged store.

## 1.25.3

## 1.25.2

### Patch Changes

- [#2443](https://github.com/reddb-io/reddb/pull/2443) [`c9a92f4`](https://github.com/reddb-io/reddb/commit/c9a92f4db670e4eeddaaf2165a6fc5ac63c97f18) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Defer reuse of physically removed B-tree and overflow pages until their removal
  from the collection catalog is durable. Preserve pending reclamation across
  reopen with an optional paged-metadata ledger, and publish physical delete
  batches without serializing unchanged survivors. Add crash/reuse, tree-shrink
  and repeated-reopen storage regressions. Older readers can ignore the new
  ledger; older writers do not preserve its reclamation state, so writer
  downgrades require a separately qualified recovery procedure.

  Previously corrupted stores require a separate recovery procedure.

## 1.25.1

### Patch Changes

- [#2434](https://github.com/reddb-io/reddb/pull/2434) [`01d2ebf`](https://github.com/reddb-io/reddb/commit/01d2ebfe3d8679bf67f136aed7d34f6331ccb47a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reclaim obsolete table history in bounded background batches for writable
  standalone embedded runtimes. Avoid copying row payloads during VACUUM and
  planner statistics collection, and bound cardinality and histogram working sets.
  Rebalance deleted B-tree pages iteratively so cascading merges do not retain
  page buffers from every level on a maintenance worker's stack.
  Reuse trees after completed physical delete batches instead of re-encoding
  unchanged survivors at the next checkpoint, with revision checks that retain
  full validation after untracked edits.

- [#2434](https://github.com/reddb-io/reddb/pull/2434) [`9b80b83`](https://github.com/reddb-io/reddb/commit/9b80b83b31d72efaa7e4c2d4d1d1bd1ff39abe87) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fence bulk row insertion through its WAL capture or append so a checkpoint cannot publish an unfinished batch that starts during serialization. Add forced-crash regressions for explicit transactions and acknowledged autocommit batches.

- [#2434](https://github.com/reddb-io/reddb/pull/2434) [`eaa4edf`](https://github.com/reddb-io/reddb/commit/eaa4edf7dfbfa28daf9e06bb9240d1535237850e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fence row mutations and delete stamps through their WAL append against checkpoint
  publication. Transactions starting during a checkpoint cannot leak uncommitted
  rows, and concurrent acknowledged autocommit updates retain their recovery WAL.

- [#2434](https://github.com/reddb-io/reddb/pull/2434) [`633925e`](https://github.com/reddb-io/reddb/commit/633925e76a67096784565a4b5d2e2b1d09dc7654) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Exclude unfinished row versions from crash-recoverable checkpoints and retain
  their committed preimages. Invalidate checkpoint reuse when transaction outcomes
  change, and fence commit WAL publication with visibility so a concurrent
  checkpoint cannot discard a durable commit's recovery records.

- [#2434](https://github.com/reddb-io/reddb/pull/2434) [`977b100`](https://github.com/reddb-io/reddb/commit/977b10025a44bd9e74ceea8e4c5ef3fd739034d6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Restore shared column names on owned reads of reopened positional rows. Preserve
  untouched values during SQL updates and include positional rows when rebuilding
  secondary indexes without changing the file format or copying payloads again.

- [#2434](https://github.com/reddb-io/reddb/pull/2434) [`fbbfb40`](https://github.com/reddb-io/reddb/commit/fbbfb40827060ffcdf37c3ab99541fc9778dcf53) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep captured transaction inserts and row upserts out of published B-tree pages until their committed WAL is durable. This prevents incidental pager flushes from recovering unfinished inserts or delete stamps after a crash. Add crash regressions for INSERT, bulk INSERT, UPDATE and DELETE with open, rolled-back and committed transactions.

## 1.25.0

### Minor Changes

- [#2440](https://github.com/reddb-io/reddb/pull/2440) [`85bd8e8`](https://github.com/reddb-io/reddb/commit/85bd8e8cdb998f8c67086d6c406a55b79a0c140d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Release the KV/SQL performance and durable-write cycle as 1.25: publish
  single-file KV replacements atomically, share durable grouped commits, avoid
  redundant overflow checkpoints and reserve bounded WAL headroom. Preserve both
  durability barriers, fence uncertain publication failures until reopen, and
  restore indexed SQL/KV reads and recovery metadata. Existing storage and wire
  formats remain unchanged. Full snapshots still cause pauses; measured results
  and upgrade boundaries are documented in docs/release/v1.25.0.md.

### Patch Changes

- [#2431](https://github.com/reddb-io/reddb/pull/2431) [`51d4a6d`](https://github.com/reddb-io/reddb/commit/51d4a6deeaf73c63564b31415cd5e8d0c0de139b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Bound materialization for simple table LIMIT/OFFSET windows and avoid reserving
  memory for skipped rows or arbitrarily large requested limits.

- [#2439](https://github.com/reddb-io/reddb/pull/2439) [`6eb66dc`](https://github.com/reddb-io/reddb/commit/6eb66dc7a6cfa05b31961d3fad6324923c0c6b95) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Enforce the configured read-result byte ceiling with bounded JSON serialization,
  add materialized-read concurrency admission, and apply cooperative query deadlines
  to existing read work checkpoints. Output streams charge cumulative payload bytes.
  Mutation acknowledgements remain outside read-result limits; operator/cgroup and
  materialization limits remain necessary for memory and non-cooperative work.

- [#2428](https://github.com/reddb-io/reddb/pull/2428) [`bd94c3d`](https://github.com/reddb-io/reddb/commit/bd94c3d0590342d7a24999719a5dba3605e0f1f6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Use segment key indexes for KV point reads instead of materializing entire collections, while retaining MVCC version selection and recovery behavior.

- [#2432](https://github.com/reddb-io/reddb/pull/2432) [`a3af4d6`](https://github.com/reddb-io/reddb/commit/a3af4d6261f05fcc2dccd5caca178c5ddf6936a3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Extract KV read values directly from indexed candidates instead of cloning whole rows, preserving snapshot visibility and mutation behavior.

- [#2433](https://github.com/reddb-io/reddb/pull/2433) [`dd8fcc1`](https://github.com/reddb-io/reddb/commit/dd8fcc19da3c3274ef354e28daf447e919e37b93) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Retain active statement snapshot horizons through query completion so concurrent
  VACUUM cannot reclaim versions still needed by ordinary or nested reads.

- [#2441](https://github.com/reddb-io/reddb/pull/2441) [`9ea24de`](https://github.com/reddb-io/reddb/commit/9ea24de1acb13edbe97cd2b47410387afb0fda18) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Update rustls-webpki to 0.103.16 and webpki-roots to 1.0.10 across the workspace,
  Python driver and Node addon lockfiles. Reject distrusted emSign intermediate
  keys and remove the affected bundled root, addressing RUSTSEC-2026-0382 and
  RUSTSEC-2026-0381. Connections using affected certificate chains may now fail
  verification; replace the chain rather than disabling verification.

- [#2429](https://github.com/reddb-io/reddb/pull/2429) [`2169185`](https://github.com/reddb-io/reddb/commit/2169185b50d0915cb384b30d04f3994d86eba052) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve row versions required by snapshot transactions that excluded an older
  writer. VACUUM now retains that snapshot's horizon after the writer commits and
  releases it when the reader commits or rolls back.

## 1.24.15

### Patch Changes

- [#2426](https://github.com/reddb-io/reddb/pull/2426) [`c7ad27f`](https://github.com/reddb-io/reddb/commit/c7ad27f777d02f013745094fd92458af401b5aa0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve aborted transaction outcomes during VACUUM so rolled-back inserts cannot
  become visible again, including in collections outside a targeted vacuum.

## 1.24.14

### Patch Changes

- [#2423](https://github.com/reddb-io/reddb/pull/2423) [`9aab8ea`](https://github.com/reddb-io/reddb/commit/9aab8ea1accaed0fcdf6d9ef31d4d675f811d7bc) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reject main-file-only remote backups of existing paged stores even when they are opened with embedded options. Those stores also require physical metadata sidecars; restoring only the main file can lose declared collection models. Require the existing complete, fenced physical-directory backup path rather than advertising an incomplete snapshot as successful. Self-contained embedded backups remain supported.

## 1.24.13

### Patch Changes

- [#2422](https://github.com/reddb-io/reddb/pull/2422) [`aad592b`](https://github.com/reddb-io/reddb/commit/aad592be509b4a315ca7c28e570fd5ab3b02b60c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Build each catalog model snapshot from one physical metadata observation instead of reloading it independently for indexes, graph projections and analytics jobs. Serverless readiness checks evaluate native completeness directly without computing unrelated metadata-repair diagnostics. Compute aggregate readiness from one health observation and reuse that observation in catalog HTTP responses, instead of recomputing the complete health report for each scalar flag. Preserve index reconciliation, readiness criteria and fallback behavior while reducing repeated work and publication-lock waits during checkpoints.

  Reuse the caller's catalog snapshot for health and consistency diagnostics, and release the runtime connection-pool lock before storage inspection.

- [#2420](https://github.com/reddb-io/reddb/pull/2420) [`94f3a01`](https://github.com/reddb-io/reddb/commit/94f3a01fdf20d605f27b67bf29e91dd3abd626ef) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve collection definitions when embedded options open an existing paged database. Persist and remove those contracts through the physical metadata path so document updates retain their declared model after checkpoint and restart.

## 1.24.12

### Patch Changes

- [#2418](https://github.com/reddb-io/reddb/pull/2418) [`d16d332`](https://github.com/reddb-io/reddb/commit/d16d3329c293380c454a285495cd12451640afbc) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fence WAL offset reset against outstanding durable commit acknowledgements and
  flusher state publication. A checkpoint could previously discard an enqueued
  record or reset its offsets before a waiting writer observed durability, leaving
  that writer waiting for an offset in the previous WAL. Allow the flusher to drain
  existing commit leases while reset is waiting, and prevent stale flush results
  from being published after reset. The WAL format is unchanged.

## 1.24.11

### Patch Changes

- [#2415](https://github.com/reddb-io/reddb/pull/2415) [`8b12481`](https://github.com/reddb-io/reddb/commit/8b12481195dd8444f9012cb0921a0e1eec26507c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep physical metadata, health and authority inspection from publishing native
  artifacts or healing metadata files. Preserve explicit maintenance and recovery
  as the paths that publish repairs.

  Drain periodic background workers when the last foreground runtime or connection
  closes, so an active weak upgrade cannot retain the database lock after close.
  Unpark idle workers rather than waiting for their next timer tick.

  Reject paged RDDB stores in embedded SCRUB and salvage before scanning payloads.
  Recognize either paged superblock so a damaged primary cannot cause embedded
  recovery to misinterpret stored values or load a large paged file for carving.

- [#2417](https://github.com/reddb-io/reddb/pull/2417) [`ecc8954`](https://github.com/reddb-io/reddb/commit/ecc8954d2c986c5cabc8fe4cde504696e60a948a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Honor the stderr destination for slow-query events without creating fallback
  files. If a configured slow-query file or its directory cannot be opened,
  report the error and use stderr instead of panicking during database startup.
  Keep sampling, the bounded nonblocking writer and the telemetry ring store.

## 1.24.10

### Patch Changes

- [#2412](https://github.com/reddb-io/reddb/pull/2412) [`7d1328a`](https://github.com/reddb-io/reddb/commit/7d1328a638dd96a531f4ef44ceda94e340572c3a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep catalog and health observations from cloning collection payloads or rebuilding
  native search artifacts. Build native artifacts once per physical publication,
  and report health's metadata validation scope explicitly. Preserve descriptor
  consistency checks and leave full artifact decoding to explicit inspection.

  Honor CREATE INDEX IF NOT EXISTS before rebuilding an existing index, and fail
  opening a paged store when a collection root or entity payload cannot be decoded
  instead of silently returning a partial database.

## 1.24.9

### Patch Changes

- [#2410](https://github.com/reddb-io/reddb/pull/2410) [`45c5330`](https://github.com/reddb-io/reddb/commit/45c5330b20dbf4916f8284deb1049725e12b96a9) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep a failed consumed-freelist-trunk fence pending across allocation retries.
  Synchronize both superblocks before reusing any loaded free page after an I/O
  error, so retrying an allocation cannot bypass the durable ownership change.

- [#2408](https://github.com/reddb-io/reddb/pull/2408) [`45979e9`](https://github.com/reddb-io/reddb/commit/45979e95214af10014b609e07c6ce4cacea71838) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse retired paged checkpoint generations after durable catalog publication,
  preserving active readers and retirement roots across restarts. Bound checkpoint
  and WAL-reconciliation payload batches, reuse free pages for allocator metadata,
  and fence consumed freelist ownership before reuse and superblock recovery.

## 1.24.8

### Patch Changes

- [#2405](https://github.com/reddb-io/reddb/pull/2405) [`725daac`](https://github.com/reddb-io/reddb/commit/725daacc9cd760b8cd56c32b24b5b4033b4a4e94) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve stored segment sequence identities when opening and replaying paged stores. Serialize automatic inserts after the segment assigns their identity, borrowing the final row instead of cloning its payload. Keep completed inline inserts reusable at checkpoints only when exactly that fenced mutation changed the manager; retain full comparison for untracked edits, publication changes and versioned rows. Seed reuse after durable WAL tree reconciliation to avoid immediately rebuilding recovered history. WAL acknowledgement, visibility checks and durable catalog publication remain required.

## 1.24.7

### Patch Changes

- [#2402](https://github.com/reddb-io/reddb/pull/2402) [`dfa2d5d`](https://github.com/reddb-io/reddb/commit/dfa2d5d90224dfdadf22542f1912c1392bace5ac) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Avoid cloning complete collections while computing checkpoint metadata fingerprints and catalog observations used by DDL validation. Visit borrowed rows in the existing stable ID order for fingerprints, retaining identical values with compact row references instead of duplicate payloads. Keep unchanged collection checkpoints reusable when rollback or vault visibility changes affect only other collections, using a shared frozen visibility snapshot and borrowed row-header checks.

## 1.24.6

### Patch Changes

- [#2400](https://github.com/reddb-io/reddb/pull/2400) [`0873711`](https://github.com/reddb-io/reddb/commit/0873711ffb2a1468ad3c71a387d530edc996d049) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse unchanged paged collection trees and physical metadata fingerprints during checkpoints. Track segment mutations, rollback visibility and pending vault publication so checkpoint reuse preserves acknowledged data and existing durable publication ordering.

## 1.24.5

### Patch Changes

- [`441547f`](https://github.com/reddb-io/reddb/commit/441547f17c5ba1428027d3f3e5bca3e70321d3de) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve the published tree generation when a paged checkpoint fails. Build changed trees separately, synchronize their pages before publishing the catalog, and reuse unchanged trees to avoid rewriting the database on every checkpoint. Serialize borrowed entities to reduce checkpoint memory overhead.

## 1.24.4

### Patch Changes

- [`b11be99`](https://github.com/reddb-io/reddb/commit/b11be992a97462c37c5b24929772379f31caf7b6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve dirty data pages evicted while publishing freelist trunks during checkpoint. Include them in the WAL-first, double-write-protected flush batch to prevent acknowledged data from reverting after a cold reopen.

## 1.24.3

### Patch Changes

- [#2396](https://github.com/reddb-io/reddb/pull/2396) [`fbf420c`](https://github.com/reddb-io/reddb/commit/fbf420c9386325a3528757e53e4ec8a5349c8916) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Replay committed paged WAL actions into memory before building replacement trees, and synchronize replacement pages before publishing their catalog roots. Interrupted recovery no longer spills intermediate historical tree mutations over the published checkpoint. Unchanged trees are retained, auxiliary WAL records remain available to runtime recovery, and old metadata overflow pages are recycled only after the replacement catalog is durable.

  Balance leaf splits by occupied bytes so mixed-width records fit on both pages during replay and live writes.

## 1.24.2

### Patch Changes

- [#2394](https://github.com/reddb-io/reddb/pull/2394) [`c6b0e84`](https://github.com/reddb-io/reddb/commit/c6b0e848277d41af36c524b77f2219e58af36904) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Recover the pager allocation floor from the physical file extent before allocating after a crash. Pages written by cache eviction or double-write recovery can reach disk before the allocation counter in the superblock; reopening could otherwise allocate over those existing pages. Partial trailing pages are reserved without being trusted, and read-only opens do not change the file.

## 1.24.1

### Patch Changes

- [#2392](https://github.com/reddb-io/reddb/pull/2392) [`f4c2a02`](https://github.com/reddb-io/reddb/commit/f4c2a02cfbde85db3c0129e73383e73fb499e1f3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Concurrent DDL no longer corrupts the internal B-trees (`red.control_events`, `red_index_registry`, `red_stats`). Several processes running the same idempotent migration at once could leave every later `CREATE TABLE` / `ALTER TABLE` failing, or wedge the server at capacity. DDL statements now run one at a time; a DDL that cannot get the catalog lock within `concurrency.locking.deadlock_timeout_ms` fails with a retryable error instead of running unlocked. Single-row writes into one table no longer race each other inside its B-tree, and the physical metadata file is replaced atomically.

## 1.24.0

### Minor Changes

- [#2357](https://github.com/reddb-io/reddb/pull/2357) [`88dfc21`](https://github.com/reddb-io/reddb/commit/88dfc2183a40f462557694e476cab1ca83513d53) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Drop the `postinstall` download from `@reddb-io/cli` and `@reddb-io/sdk`. The `red` binary now ships as per-platform npm packages (`@reddb-io/red-linux-x64`, `-linux-x64-musl`, `-linux-arm64`, `-linux-arm64-musl`, `-linux-arm`, `-darwin-x64`, `-darwin-arm64`, `-win32-x64`) declared as `optionalDependencies`, so the package manager installs only the one for your OS/CPU/libc. Installs run no script and need no network beyond the registry, and work with `--ignore-scripts`. Don't install with `--omit=optional`. `REDDB_BIN` still overrides; `REDDB_SKIP_POSTINSTALL`, `REDDB_POSTINSTALL_VERSION` and `REDDB_POSTINSTALL_REPO` are gone.

- [#2391](https://github.com/reddb-io/reddb/pull/2391) [`a88cab4`](https://github.com/reddb-io/reddb/commit/a88cab431df12fc720ca9cff377fdc3cfb53dae2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Expose the native Blob Cache over authenticated HTTP with tenant-scoped namespaces, hard TTL, binary values, existence probes and key/prefix/tag/namespace invalidation. The remote JavaScript client now uses application-authorized endpoints for tag invalidation and namespace flush, without requiring an operator credential. Align cache policy types with the implemented HTTP contract.

### Patch Changes

- [#2337](https://github.com/reddb-io/reddb/pull/2337) [`5554c50`](https://github.com/reddb-io/reddb/commit/5554c5049bbf40440330cb956b2bf4c064528e85) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Refuse a second writer process on an embedded single-file `.rdb` instead of letting the last one to close silently discard the other's commits, and reuse checkpoint space so the file no longer grows by a full snapshot on every open/close.

- [#2339](https://github.com/reddb-io/reddb/pull/2339) [`8481d83`](https://github.com/reddb-io/reddb/commit/8481d831a7461e3f2111f8bb2cd9a14b46d7dfbd) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Skip republishing an embedded `.rdb` snapshot that is byte-identical to the durable one over an empty WAL, so closing a store no longer rewrites the whole image two or three times.

- [#2371](https://github.com/reddb-io/reddb/pull/2371) [`c59f367`](https://github.com/reddb-io/reddb/commit/c59f3677205d0685b0f261d35124adbb7bf95c62) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix an unauthenticated remote crash: a SQL statement containing a multi-byte character (for example `SELECT 'héllo'`) made the server panic and, because release builds abort on panic, exit. The keyword matchers that sliced the statement at a fixed byte offset now return "no match" instead. The SPARQL parser had the same class of bug (its byte cursor advanced by 1 after reading a multi-byte character) and could additionally loop forever, growing memory without bound, on any token it did not recognise (`;`, `!`, an emoji); both are fixed.

- [#2338](https://github.com/reddb-io/reddb/pull/2338) [`9acffe7`](https://github.com/reddb-io/reddb/commit/9acffe78f0dfa0999e37c391acfb045380bcd36c) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Stop an embedded store from growing on every open: config writes now replace a key's earlier value instead of appending a row, and reading a config key returns its latest value.

- [#2340](https://github.com/reddb-io/reddb/pull/2340) [`f94069f`](https://github.com/reddb-io/reddb/commit/f94069fc4c6596bc8fd69dd0dcf3f4cd751100d1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Skip config writes that would store the value a key already holds, so opening an embedded store no longer issues dozens of durable WAL appends and fsyncs to re-seed unchanged config.

- [#2384](https://github.com/reddb-io/reddb/pull/2384) [`2e44b72`](https://github.com/reddb-io/reddb/commit/2e44b72adb3831940deafe6ffe66d21d9d3f2aae) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Standalone RedWire TLS now uses the runtime authentication store. Valid session tokens work over `reds://`, and authenticated servers reject anonymous connections instead of treating the TLS listener as an unauthenticated server.

- [#2387](https://github.com/reddb-io/reddb/pull/2387) [`ce1d71b`](https://github.com/reddb-io/reddb/commit/ce1d71b6d2958b3c8c2bf64de82a30b21b73e0df) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Refuse online operational-directory backups that would omit the required physical sidecars, while retaining the existing single-file backup and restore path.

- [#2385](https://github.com/reddb-io/reddb/pull/2385) [`05e7f58`](https://github.com/reddb-io/reddb/commit/05e7f589e37ac1ada27cb9b3d3fc554c36118105) Thanks [@filipeforattini](https://github.com/filipeforattini)! - S3 backup requests can use a mounted, atomically rotated JSON file with scoped temporary credentials. Each request signs the current session token and rejects unavailable, expired or mismatched credentials without falling back to static keys.

- [#2377](https://github.com/reddb-io/reddb/pull/2377) [`3c55719`](https://github.com/reddb-io/reddb/commit/3c55719795ae5b3784b8b6260bee8f2f65a392c3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `CREATE UNIQUE INDEX` is now enforced for BTREE, the default method, as well as HASH, for single-column and composite keys. It was accepted and listed as unique but never checked, so duplicate keys went in silently. The check covers INSERT, `ON CONFLICT`, bulk and columnar inserts, and now UPDATE: an UPDATE onto an existing key is rejected, as is a statement whose rows would collide with each other (`UPDATE t SET id = 9`). A NULL key never conflicts with another NULL, as in a composite key and in a declared UNIQUE constraint; a single-column unique HASH index used to reserve the NULL key. `CREATE UNIQUE INDEX` over rows that already hold a duplicate key is refused, and the dead versions left by earlier UPDATEs or DELETEs no longer count as duplicates. Dropping a BTREE index also drops its lookup pocket, so an index of the same name can be recreated. Reopening a database never refuses: an index created by an older release over data that already holds duplicates is rebuilt as it was, and the duplicates stay until they are fixed. Data already duplicated by older releases is not repaired.

- [#2375](https://github.com/reddb-io/reddb/pull/2375) [`e69edf1`](https://github.com/reddb-io/reddb/commit/e69edf1d948a091319aedecafb3657918c47a988) Thanks [@filipeforattini](https://github.com/filipeforattini)! - A composite `CREATE UNIQUE INDEX … USING HASH` now keys on every column. It keyed on the first column only, so `(x,'2')` was rejected as a duplicate of `(x,'1')`. A row with a NULL or missing column has no key and never conflicts, as with declared UNIQUE constraints. `UNIQUE` combined with `USING BITMAP`, `SPATIAL` or `H3` is now a parse error instead of being accepted and never enforced. Single-column indexes keep their key encoding, so existing indexes, which are rebuilt from the table rows when a database opens, are unaffected.

## 1.23.4

### Patch Changes

- 5ac018a: Fix missing RedWire CLI SELECT rows by using the existing typed full-result query path instead of interpreting a summary-only reply as rows. Pin actual column/value output in the cross-binary regression for all row formats. Includes the accumulated 1.23.3 changes, whose publication was stopped during artifact verification; see the v1.23.4 upgrade notes for persisted expression/function compatibility and memory-evidence limits.

## 1.23.3

### Patch Changes

- Reduce graph and exact-vector query allocations, enforce shared memory admission before mutation and graph expansion, and preserve logical identity, MVCC, RLS and recovery behavior. Context expansion now deduplicates ordered physical-edge streams with constant ID state and bounds retained candidates by the edge allowance. Includes the accumulated query/transport fixes and persisted collection-expression and invoker-function building blocks on main. See the v1.23.3 upgrade notes before enabling persisted expressions or functions; older writers must not be used on databases relying on those contracts. Allocation/admission regressions do not establish competitive latency or throughput parity.

## 1.23.2

### Patch Changes

- [#2069](https://github.com/reddb-io/reddb/pull/2069) [`03bb1bc`](https://github.com/reddb-io/reddb/commit/03bb1bcd6476e4d555fa9434f5d47bd337ae88da) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Expose the reversible legacy sidecar-to-zoned store conversion as `red migrate-pager-zone --path <FILE>` so applications can safely upgrade pre-1.23 databases before opening them.

## 1.23.1

### Patch Changes

- Hot-path performance sweep (PRs [#2010](https://github.com/reddb-io/reddb/issues/2010), [#2012](https://github.com/reddb-io/reddb/issues/2012), [#2014](https://github.com/reddb-io/reddb/issues/2014)): allocation-free probe keys and group-by steady state, `entry()`-based single lookups, `swap_remove`/`retain`/`drain` in maintenance structures, top-K without full sorts, `Var` interned behind `Arc<str>`, O(1) zero-alloc plan-cache hits, columnar transpose by move, and a borrowed WAL encode path (byte-format unchanged, proven byte-identical). Zero-alloc ratchet extended to cover the new hot paths. No API, wire, or on-disk format changes.

## 1.23.0

### Minor Changes

- Geo/spatial minor: disk-resident H3 spatial indexing and composable geofencing.

  - **GEO_WITHIN(point, POLYGON(...))** — point-in-polygon geofencing as a plain
    boolean predicate that composes with the rest of the WHERE clause (AND/OR/NOT),
    planner-accelerated through the H3 polyfill cover with EXPLAIN visibility
    (PRD [#1939](https://github.com/reddb-io/reddb/issues/1939)).
  - **POLYGON(...)** — variadic polygon constructor over a flat lat/lon list.
  - **Disk-resident H3 spatial index** over the disk B-tree, retiring the in-RAM
    rstar index: H3_INDEX, H3_RING, H3_TO_LATLNG, nearest-neighbour and radius
    search backed by the pager (PRD [#1932](https://github.com/reddb-io/reddb/issues/1932)).
  - **ORDER BY computed aliases** — sorting by a computed projection alias
    (e.g. `GEO_DISTANCE(...) AS dist ... ORDER BY dist`) is now deterministic;
    the sort materializes ORDER-BY-referenced computed keys before ordering
    ([#1982](https://github.com/reddb-io/reddb/issues/1982)).
  - **GeoJSON `Point` recognition** — document fields holding a GeoJSON
    `{"type":"Point","coordinates":[lon, lat]}` value are recognized as
    geographic points end to end (H3 indexing, spatial search, coverage
    hints), read longitude-first per RFC 7946; other GeoJSON geometries
    stay out ([#1943](https://github.com/reddb-io/reddb/issues/1943)).
  - Geo scalars catalogued and documented: GEO_DISTANCE, GEO_BEARING, HAVERSINE,
    VINCENTY, GEO_WITHIN, POLYGON — llms.txt and the spatial guide regenerated
    from the engine's own catalog.
  - Didactic storage-integrity read errors: checksum failures name the
    zone/page/collection, fail closed, and map to data-corrupted SQLSTATEs
    at the wire ([#1963](https://github.com/reddb-io/reddb/issues/1963)).

## 1.22.0

### Minor Changes

- Document DML overhaul — UPDATE surface + nested SET (ADR 0067, PRD [#1703](https://github.com/reddb-io/reddb/issues/1703), completing the clean break started in v1.21.0):

  - **UPDATE model markers removed.** `UPDATE <c> DOCUMENTS SET …`, `UPDATE <c> ROWS SET …`, and `UPDATE <c> KV SET …` are **rejected** with a didactic error — the catalog already knows the collection's model, so unmarked `UPDATE <c> SET …` infers it. `NODES`/`EDGES` markers stay (a graph holds both record kinds). Dotted assignment targets (`SET a.b.c = …`) now parse for all targets and are validated by the analyzer against the catalog model.
  - **Nested document SET** deep-merges dotted paths into the document body (intermediate objects created only where absent, siblings preserved), guarded against dotted paths through scalar/array intermediates and respecting the reserved-field rule.
  - **Docs re-canonicalized**: the Documents teaching surface uses the inline/unmarked forms throughout, with a new Identifier-vs-data case-rule section (identifiers fold case; JSON body keys are matched exactly).

  All published drivers (js, js-client, cpp, dart, dotnet, go, java, kotlin, php, python, python-asyncio, zig, client) emit the unmarked document UPDATE form in this release.

## 1.21.0

### Minor Changes

- Document DML overhaul (ADR 0066/0067, PRD [#1703](https://github.com/reddb-io/reddb/issues/1703)). The document write surface is redesigned around one canonical form:

  - **Inline strict-JSON literals are the only way to write JSON in RQL** — `INSERT INTO events DOCUMENT VALUES ({"level":"info"})`. The quoted-string coercion (`VALUES ('{…}')`) and the ceremonial `(body)` column list are rejected with didactic errors that name the sanctioned form; legacy `_ttl` metadata columns point at `WITH TTL`.
  - **`JSON_PARSE(<expr>)`** added as the explicit string→JSON conversion for runtime-string cases.
  - **Array literals parse losslessly** into a native array; vector-vs-JSON is resolved from the target's type at analysis/runtime instead of committing to an f32 vector at parse time (large integers destined for JSON no longer corrupt).
  - **Reserved envelope field names** (`rid`, `collection`, `kind`, `tenant`, `created_at`, `updated_at`) are enforced against user data at write time, with an error that names the field, the reserved set, and the rename recourse.
  - **The `DOCUMENT` marker is an optional idempotent model assertion**: unmarked `INSERT INTO c VALUES ({…})` infers the model from the catalog (existing document collection → document write; existing non-document → model error; unknown → didactic error), and `DOCUMENT` bootstraps-or-validates the collection's model.

  Published JS, js-client, and PHP/Python drivers flip to the inline form in this same release (no deprecation window — stated maintainer policy).

## 1.20.0

## 1.18.0

### Minor Changes

- minor release

## 1.17.0

### Minor Changes

- [#1517](https://github.com/reddb-io/reddb/pull/1517) [`f1f286d`](https://github.com/reddb-io/reddb/commit/f1f286ddfa034ad07826cd1bf75ab8941c21b2ac) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Harden release provenance with aggregate checksum manifests, GitHub Artifact
  Attestations, GHCR provenance/SBOM attestations, expanded release verification
  notes, and public support/release policy docs.

## 1.16.0

### Minor Changes

- testing maturity checkpoint

## 1.13.0

### Minor Changes

- [`99c9d9b`](https://github.com/reddb-io/reddb/commit/99c9d9bfa7ce40351d38d71cec8da752dd331745) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Centralize operational topology, monorepo contract authorities, client routing membership, queue lifecycle delivery, and parameterized statement execution.

## 1.12.0

### Minor Changes

- [#1308](https://github.com/reddb-io/reddb/pull/1308) [`a474ddb`](https://github.com/reddb-io/reddb/commit/a474ddb12045258a755d0c485974300838e6347a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Cluster bootstrap & operational telemetry groundwork.

  - **Cluster bootstrap authority**: fail-closed seam for cluster-shaped auth bootstrap ([#1229](https://github.com/reddb-io/reddb/issues/1229)), real auth-store wiring for cluster vault first boot ([#1231](https://github.com/reddb-io/reddb/issues/1231)), write-if-absent initial config on fenced bootstrap manifest apply ([#1232](https://github.com/reddb-io/reddb/issues/1232)), bootstrap-completion marker observed at boot through the authority seam ([#1230](https://github.com/reddb-io/reddb/issues/1230)), and cloud policy-first bootstrap manifest protections ([#1233](https://github.com/reddb-io/reddb/issues/1233)).
  - **Helm/Compose**: cluster bootstrap contract documented and render-checked; cluster members carry no bootstrap credentials, gated cluster auth/vault path with fail-closed messaging ([#1234](https://github.com/reddb-io/reddb/issues/1234)), plus duplicate/concurrent bootstrap drills ([#1235](https://github.com/reddb-io/reddb/issues/1235)).
  - **Durability**: collision-proof WAL backup temp paths so segment digests stay honest ([#1294](https://github.com/reddb-io/reddb/issues/1294)).
  - **Operational telemetry**: Phase-0 substrate contract (ADR 0060) defining the store/read-model boundary, retention/cardinality budgets, and redaction rules ahead of the metric slices ([#1247](https://github.com/reddb-io/reddb/issues/1247)).
  - **Process**: binding merge gate + green ratchet on `main` (ADR 0059, [#975](https://github.com/reddb-io/reddb/issues/975)).

## 1.11.0

### Minor Changes

- [#1206](https://github.com/reddb-io/reddb/pull/1206) [`6f29076`](https://github.com/reddb-io/reddb/commit/6f29076fe701822d0f576fa9cf49ec5d67b8f94a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Centralize operational topology, monorepo contract authorities, client routing membership, queue lifecycle delivery, and parameterized statement execution.

## 1.10.1

## 1.10.0

## Unreleased

### Added

- `QueueLifecycle` gains three new methods on the canonical surface:
  `pop`, `delete_with_state`, `move_between_queues`
  ([#539 follow-up](https://github.com/reddb-io/reddb/issues/539),
  [#716](https://github.com/reddb-io/reddb/issues/716)). Lifecycle
  wrappers delegate to new `QueueStore` trait methods
  (`pop_available`, `delete_with_state`, `move_to_queue`) implemented
  on all three stores — `InMemoryQueueStore` (semantic implementation
  with proper tombstone routing), `PrimaryQueueStore` (shims to the
  existing `queue_delivery::*` MVCC-aware paths), and
  `ReplicaQueueStore` (returns `ReplicaImmutable`).

- Every queue command handler in `runtime/impl_queue.rs` (Pop, Peek,
  Purge, Read, Claim, Ack, Nack, Move) now routes through
  `QueueLifecycle` instead of `queue_delivery::*` directly
  ([#716](https://github.com/reddb-io/reddb/issues/716)). The lifecycle
  is the single funnel for every mutation on a queue; `queue_delivery`
  shrinks to an implementation detail of the primary store and will be
  fully inlined in a later slice. Wire output is byte-identical
  (existing transport tests unchanged).

- Domain vocabulary for **Live queue wait**, **Ephemeral notification**,
  and **Durable stream** + **ADR 0028** establishing the boundary
  between the three primitives so the queue lifecycle does not absorb
  incompatible semantics. First-cut `QUEUE READ ... WAIT` semantics
  scoped (autocommit-only, explicit duration, server-side max cap,
  Prometheus telemetry).

### Notes

- The `## Unreleased` entries below carried the NEON + QUEUE ACK
  delivery_id work shipped in v1.6.0; they have been moved under that
  release heading where they belong.

## 1.6.0

### Added

- TurboQuant NEON scoring kernel on the canonical blocked-by-32 layout
  ([#692](https://github.com/reddb-io/reddb/issues/692),
  [PRD #688](https://github.com/reddb-io/reddb/issues/688),
  [ADR 0024](https://github.com/reddb-io/reddb/blob/1761d1cbf8173a77e99499141e2820bb88a9273c/.red/adr/0024-turboquant-encoded-storage-layout.md)). aarch64
  hosts now get SIMD scoring on TurboQuant — `select_scorer()` picks
  `NeonScorer` (NEON is mandatory in the AArch64 base ISA) and falls back to
  scalar on every other arch. The kernel reads aligned 128-bit lanes
  straight from `BlockedCodeStorage::block_codes(...)` with no per-query
  gather, uses `vqtbl1q_u8` for nibble lookups, and finishes with
  `vfmaq_f32` so output is bit-identical to `ScalarScorer` (the contract
  the AVX2/AVX-512BW slices already enforce). Equivalence test gated
  `#[cfg(target_arch = "aarch64")]`; release matrix already builds
  aarch64-gnu natively on a Blacksmith ARM runner and aarch64-musl via
  `messense/rust-musl-cross` so no new build deps are introduced.

- `QUEUE ACK` / `QUEUE NACK` accept the server-issued opaque `delivery_id`
  alongside the legacy `(queue, group, message_id)` tuple
  ([#627](https://github.com/reddb-io/reddb/issues/627),
  [ADR 0026](https://github.com/reddb-io/reddb/blob/1761d1cbf8173a77e99499141e2820bb88a9273c/.red/adr/0026-delivery-id-wire-shape.md)). New RQL syntax:
  `QUEUE ACK <queue> [GROUP <group> '<message_id>'] [WITH delivery_id = '<base32>']`.
  The same wire shape applies to all four transports (redwire, gRPC,
  Postgres-wire, HTTP). When both handles are supplied, `delivery_id` wins
  unconditionally — a stale `delivery_id` returns an error instead of
  falling back to the tuple.

### Deprecated

- ACK/NACK by the legacy `(queue, group, message_id)` tuple. The tuple path
  still works in this release but emits a rate-limited server-side
  deprecation log line (per connection + queue, one entry per minute). The
  tuple path will be removed one minor release after this one — drivers
  should switch to sending `delivery_id`, which is already returned by
  `QUEUE READ` / `QUEUE CLAIM`.

## 1.5.0

### Minor Changes

- Policy-first auth, governance guardrails, NFS/build infra hardening, dep maintenance

  - feat(auth): policy-first evaluator — admin is no longer a bypass ([#644](https://github.com/reddb-io/reddb/issues/644))
  - feat(auth): managed policy guardrail tracer + system-owned user integration ([#646](https://github.com/reddb-io/reddb/issues/646), [#647](https://github.com/reddb-io/reddb/issues/647))
  - feat(auth): red.registry tracer + managed config namespace enforcement ([#648](https://github.com/reddb-io/reddb/issues/648), [#649](https://github.com/reddb-io/reddb/issues/649))
  - feat(auth): policy context for system-owned/platform-scoped users ([#645](https://github.com/reddb-io/reddb/issues/645))
  - feat(server): explicit --no-auth / --dev flag for local no-password mode ([#663](https://github.com/reddb-io/reddb/issues/663))
  - fix(engine): rid/logical-identity envelope regression + KV()-in-WHERE ([#636](https://github.com/reddb-io/reddb/issues/636))
  - fix(engine): parser unbounded recursion / OOM on view body + WITHIN ([#635](https://github.com/reddb-io/reddb/issues/635))
  - fix(engine): WAL recovery commit-batch replay, dotted-tenant scoping, $secret/$config SQL, ASK envelope fixes ([#638](https://github.com/reddb-io/reddb/issues/638), [#639](https://github.com/reddb-io/reddb/issues/639), [#640](https://github.com/reddb-io/reddb/issues/640), [#641](https://github.com/reddb-io/reddb/issues/641))
  - fix(gate): pnpm build now actually builds (was 90-min workspace-test); package.json scripts straightened out
  - chore(deps): bump grpc 1.79→1.81, protobuf 1.36.10→1.36.11, toml 0.8→1.1, criterion 0.5→0.8, lz4_flex, busybox

## 1.4.0

### Minor Changes

- a60b666: 1.4.0 minor release. Raises the storage engine page size from 4KB to 16KB
  (matching InnoDB's default) for higher B-tree fanout, and grows the maximum
  inline attribute value from 1024 to 4096 bytes (now derived as `PAGE_SIZE / 4`).

  **Breaking on-disk format change:** databases written by 1.3.x and earlier use
  4KB pages and will not open under 1.4.0 — there is no in-place migration. Treat
  this as a fresh-format release.

## 1.3.1

### Patch Changes

- [`cfce794`](https://github.com/reddb-io/reddb/commit/cfce794979cbfa68d16815974c70007dfa4bad16) Thanks [@filipeforattini](https://github.com/filipeforattini)! - 1.3.1 patch release. Re-publishes the 1.3.x line across all registries (npm,
  crates.io, GHCR, GitHub Release) after the 1.3.0 npm publish was blocked by a CI
  token issue. No functional change since 1.3.0 — the parser fix ([#635](https://github.com/reddb-io/reddb/issues/635)) and the
  `GRAPH COMMUNITY ... RETURN ASSIGNMENTS` feature ([#660](https://github.com/reddb-io/reddb/issues/660)) shipped in 1.3.0 are
  included here as well.

## 1.3.0

### Minor Changes

- [`162ed9b`](https://github.com/reddb-io/reddb/commit/162ed9bed3b7161d3e6e8f31de509eb376e16cf9) Thanks [@filipeforattini](https://github.com/filipeforattini)! - **Feature: per-node community assignment from `GRAPH COMMUNITY` ([#660](https://github.com/reddb-io/reddb/issues/660)).**
  `GRAPH COMMUNITY ALGORITHM louvain RETURN ASSIGNMENTS` now emits one row per
  node `{node_id, community_id}` — the node→community map needed to colour or
  visualise nodes by community. Without the `RETURN ASSIGNMENTS` clause the
  historical per-community aggregate shape (`community_id`, `size`) is unchanged
  (backward compatible). `LIMIT` caps the per-node rows.

- [#631](https://github.com/reddb-io/reddb/pull/631) [`b189b7e`](https://github.com/reddb-io/reddb/commit/b189b7eab9ea23553548007ec5106292a834e01f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Promote the work merged since v1.2.5 to a minor release (1.3.0): new Analytics primitives + window functions are feature-level, so this is a minor, not a patch.

  **HTTP transport hardening ([#569](https://github.com/reddb-io/reddb/issues/569)).** Bounded handler concurrency via a deep
  `HttpConnectionLimiter` (hard cap → `503 Service Unavailable` + `Retry-After`
  on saturation, rejection before parse/routing), an overall per-handler
  wall-clock timeout that reclaims the limiter slot on expiry, the same shared
  cap enforced on the TLS accept loop (HTTP + HTTPS draw one cap), and Prometheus
  telemetry (`http_active_handler_threads`, `http_handler_rejected_total`,
  `http_handler_duration_seconds`, `http_handler_cap`). New config: `--http-max-handlers`,
  `--http-handler-timeout-ms`, `--http-retry-after-secs`.

  **QueueLifecycle foundations ([#527](https://github.com/reddb-io/reddb/issues/527) prereqs).** `QueueTxn` now participates in the
  caller's transaction via the runtime MVCC path so lifecycle ack/purge/delete are
  rollback-safe; the primary `QueueStore` adapter reads the legacy `queue_pending`
  state (closing the parallel meta-row divergence); and lifecycle gains
  `group_read` + `claim` methods that preserve the legacy `consumer`/`delivery_count`
  result shape. (The atomic cutover and the `delivery_id` wire handle remain
  follow-ups — the queue ACK/NACK contract is unchanged in this release.)

  **Analytics-event primitives ([#575](https://github.com/reddb-io/reddb/issues/575))** and **SDK Helper Spec v1.0 + cross-driver
  conformance ([#449](https://github.com/reddb-io/reddb/issues/449))** as previously merged on main.

  **Fix: embedding `linked_row_id` via rid envelope.** The row rid envelope
  refactor moved a query row's logical identity to the canonical `rid` key;
  `CLUSTER`/embedding writeback still keyed off the legacy `red_entity_id`
  column and silently dropped `linked_row_id`. Row→vector linkage is restored.

  Also documents that table column names persist across a file-backed reopen and
  that aggregate result columns use a single canonical `FUNC(arg)` casing —
  both verified by regression guards; these were 1.1.x-era reports already
  resolved on the 1.2 line.

### Patch Changes

- [`162ed9b`](https://github.com/reddb-io/reddb/commit/162ed9bed3b7161d3e6e8f31de509eb376e16cf9) Thanks [@filipeforattini](https://github.com/filipeforattini)! - **Fix: parser stack overflow + view filter desync ([#635](https://github.com/reddb-io/reddb/issues/635)).** Parsing a recursive
  view body could overflow the stack (the `parse_sql_command` match frame was
  oversized — extracted the CREATE arm to shrink it). Separately, the view
  rewriter merged the inner query's `filter`, but the executor prefers `where_expr`
  and nulled `filter` when present, so the merged predicate was silently dropped
  (`view_chain_resolves_recursively`); the rewriter now keeps `where_expr` in sync
  with the merged filter. Re-enables the previously quarantined view/materialized-view
  parser binaries ([#593](https://github.com/reddb-io/reddb/issues/593)/[#594](https://github.com/reddb-io/reddb/issues/594)/[#595](https://github.com/reddb-io/reddb/issues/595)/[#596](https://github.com/reddb-io/reddb/issues/596)/views).

## Unreleased

### Documentation

- New canonical SDK Helper Spec at `docs/spec/sdk-helpers.md` (v1.0). Defines
  the helper names (snake_case dot-namespaced), input shapes, output
  envelopes, error taxonomy, and per-model conformance cases for documents,
  KV, queues, transactions, vectors, graph, time-series, and probabilistic
  surfaces. The previous v0.1 draft at `docs/clients/sdk-helper-spec.md`
  now points at the canonical spec. A reference conformance harness ships
  in `crates/reddb-client/tests/conformance.rs`; other-language drivers
  port the case IDs verbatim. Refs #546.

## 1.2.0 - 2026-05-15

### Fixed

- Server and client Docker images now use `gcr.io/distroless/cc-debian13`
  so the glibc 2.39 binaries produced by the Ubuntu 24.04 release builders
  run on the runtime base. Prior 1.1.x images failed at startup with
  `version 'GLIBC_2.39' not found`.

### Breaking Changes

- Public item identity now uses the canonical RedDB ID field `rid` across
  rows, documents, KV, graph nodes, graph edges, vectors, events, CDC,
  HTTP/gRPC/MCP, and SDK-visible query results. Older public aliases such as
  `_entity_id`, `red_entity_id`, and `entity_id` are removed from public
  envelopes; graph edge endpoints are `from_rid` and `to_rid`.
- The item envelope fields `rid`, `collection`, `kind`, `tenant`,
  `created_at`, and `updated_at` are reserved system fields. New table schemas
  and supported top-level document, KV, node, and edge payloads that define
  those names fail with a reserved-field error.
- Multi-model updates are now explicit through `ROWS`, `DOCUMENTS`, `KV`,
  `NODES`, and `EDGES` targets. Compound assignment, `RETURNING`, and ordered
  `ORDER BY ... LIMIT` batches are documented as the canonical update surface;
  failed multi-item updates abort atomically without partial writes.
- Unaliased expression projections now use the rendered source expression as the
  result column name instead of the internal operator/function tag. For example,
  `SELECT UPPER(name)` now returns `UPPER(name)` and `SELECT id * 2` now returns
  `id * 2`, while explicit `AS <alias>` names still take precedence.

## 1.1.0

### Minor Changes

- [`9bef862`](https://github.com/reddb-io/reddb/commit/9bef862babe56cfbc75850c94c2b8f863a6fd8de) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Prepare the 1.1 line with parameterized query coverage across engine, transports, and drivers; ASK citation, streaming, cache, failover, audit, and gRPC/MCP surfaces; MVCC transaction recovery improvements; graph/vector/probabilistic query fixes; SDK helper APIs; and release asset hardening.

## 1.0.8

### Patch Changes

- [`c92f9e7`](https://github.com/reddb-io/reddb/commit/c92f9e7d386b459107a60a0796a25fce2c23ffc5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Bundle of work that landed since `v1.0.7`.

  **Query / engine**

  - `SELECT … LIMIT $N OFFSET $N` parameterized — completes the `$N` bind sweep (`closes [#361](https://github.com/reddb-io/reddb/issues/361)`).
  - ASK responses now include inline `[^N]` citation markers, parsed by a dedicated `CitationParser` (`closes [#393](https://github.com/reddb-io/reddb/issues/393)`).

  **Drivers**

  - **Go.** `c.Query(ctx, sql, params...)` accepts variadic `any` bind values, routed through the binary `QueryWithParams` frame when the server advertises `FEATURE_PARAMS`. Full Go → engine type mapping documented in the driver hub page (`closes [#363](https://github.com/reddb-io/reddb/issues/363)`).
  - **JS / TS.** RedWire `QueryWithParams` frame emit + `FEATURE_PARAMS` capability negotiation in the SDK and thin client.

  **Infrastructure**

  - `lru` bumped from `0.12` → `0.16`, picking up the upstream fix for the `IterMut` Stacked Borrows UB flagged by Dependabot (alerts [#19](https://github.com/reddb-io/reddb/issues/19), [#20](https://github.com/reddb-io/reddb/issues/20)).
  - CI workflows replace `arduino/setup-protoc@v3` (Node 20-deprecated) with a local `install-protoc` composite action that downloads protoc 28.3 directly. Eliminates the deprecation warning on every job.
  - Dropped the unsupported `save-always: true` input from `Swatinem/rust-cache@v2` (silently ignored but emitted a warning per build).

## 1.0.7

### Patch Changes

- [`da708d9`](https://github.com/reddb-io/reddb/commit/da708d979ed3a2289dd5da985db48879504d6b94) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Skips the stalled `v1.0.6` release. This bundles everything that landed since `v1.0.5` plus the infrastructure that makes future releases atomic.

  **Query / engine**

  - `$N` positional parameters across the query language (INSERT VALUES, SEARCH SIMILAR, SEARCH HYBRID, SEARCH TEXT, SEARCH MULTIMODAL, SEARCH SPATIAL, SEARCH INDEX — `LIMIT $N`, `MIN_SCORE $N`, `K $N`).
  - `?` positional placeholders in the parser, with mixing detection.
  - HTTP `/query` now accepts a `params` JSON array.

  **Distribution & docs**

  - Workspace crates published under the `reddb-io-*` namespace on crates.io (`reddb-io`, `reddb-io-client`, `reddb-io-server`, `reddb-io-wire`, `reddb-io-grpc-proto`, `reddb-io-client-connector`). Rust library import paths (`use reddb::…`, `use reddb_client::…`, etc.) are unchanged.
  - Per-language driver pages under `docs/clients/drivers/` (rust, python, python-asyncio, go, php, dart, cpp, zig, bun) plus a hub matrix at `docs/clients/drivers.md`.

  **Release pipeline**

  - macOS Intel binaries (`red-macos-x86_64`, `red_client-macos-x86_64`) are now produced by the release matrix.
  - Adopted [Changesets](https://github.com/changesets/changesets) for atomic version + release: the version bump and the GitHub Release tag are now produced by CI in a single step, eliminating the race that caused `@reddb-io/sdk`'s postinstall to 404 in the window between a local `pnpm version` and the release workflow finishing.
  - `postinstall` scripts now (a) print actionable recovery paths when an asset 404s and (b) skip cleanly when running from a workspace checkout (`pnpm install` in the monorepo no longer surfaces a download error).

All notable changes to this project are documented here. Versions follow
[SemVer](https://semver.org/) and the engine + locked-step npm/PyPI
packages share one number (see `scripts/check-versions.sh`).

## 1.0.0 — 2026-05-06

First stable release. Engine, drivers, and CLI move to the `@reddb-io/*`
npm org and lock at `1.0.0`.

### npm migration (#125)

- `@reddb-io/cli` — CLI launcher (was `reddb-cli`).
- `@reddb-io/sdk` — JS/TS driver (RedWire/gRPC/HTTP/embedded).
- `@reddb-io/client` — thin remote-only driver, downloads `red_client`
  binary post-install (#136, #137, #138).
- `scripts/sync-version.js` propagates engine bumps to all locked-step
  packages including `drivers/js-client/`.
- `scripts/check-versions.sh` enforces lock-step in CI.
- Legacy `reddb-cli` npm package deprecated post-publish via
  `scripts/deprecate-legacy-npm.sh` (operator-triggered, see
  `docs/release-runbook.md`).

### Engine

- UnifiedRecord storage layout (perf push closure).
- WAL lock-free append path.
- Pager striped lock to remove the global page-cache contention.
- BTree batch ingest path.
- AggregateQueryPlanner for push-down aggregates.
- IncrementalIndex maintenance.
- AI batching final cleanup (#281): synchronous `openai_embeddings`,
  `openai_prompt`, and `anthropic_prompt` Rust helpers are deprecated.
  Internal server paths now use `AiBatchClient` or the pooled
  `AiTransport` path. The mock-provider AUTO EMBED validation for 1000
  rows drops provider fan-out from 1000 requests to 1 request when the
  provider max batch is 2048, reducing the provider-wait component from
  about 100s to about 0.1s at 100ms provider latency.

### Topology (#164)

- Topology discovery PRD substantially shipped: advertiser, consumer, and
  router landed; E2E coverage in flight (#172).
- Strategic gate ADR 0009 — gate is scenario-specific, not global.

### Out of scope for this slice

- The unscoped `reddb` npm name is owned by an unrelated upstream package
  and is not deprecated.
- `drivers/python-asyncio` and `charts/reddb` follow independent version
  policies.
