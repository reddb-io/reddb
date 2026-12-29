# How to qualify regional, global and edge replication

This is the implementation sequence for [ADR 0088](../0088-regional-global-and-edge-replication.md).
Each step below needs evidence on its own candidate commit. The scenarios
are planned work. No pass result is implied by this document.

## First PR — preserve acknowledged writes across regional owner loss

Start with one regional cluster, three data members, replication factor
three, supervisor voters and quorum writes. Pick keys belonging to a known
range and keep an unrelated range active as a control. Use the current
cluster API and an external client. Make the first change a regression test
that measures what a client actually observed.

Existing coverage to extend or reuse follows.

| Test file | Useful starting points |
| --- | --- |
| [Sharded multi-writer end to end](../../../crates/reddb-server/tests/cluster_sharded_multi_writer_e2e.rs) | `three_node_automatic_hot_mirror_failover_zero_loss_and_stale_epoch_fencing`, `chaos_kill_write_while_down_restart_and_auto_rejoin_catchup` and `former_owner_resumes_mirroring_after_each_range_transfer` |
| [Multi-writer cluster drills](../../../crates/reddb-server/tests/multi_writer_cluster_drill_e2e.rs) | `failover_promotes_a_covered_replica_and_blocks_an_uncovered_one` and `issue_1539_lagging_or_broken_hot_mirror_is_not_promoted` |

1. Give every attempted mutation a unique operation ID, key and expected
   value. Keep an independent client journal outside the cluster. Record
   each response as acknowledged, definitively rejected or uncertain.
   Keep unknown outcomes separate even if a subsequent read finds the row.
2. Pause one mirror short of the next write. Wait for a successful response
   with the other mirror covering it. Immediately stop the owner before the
   slow mirror catches up. Use explicit barriers and bounded waits. A sleep
   that lets all mirrors converge before the fault misses the case.
3. Compare the promoted owner's contents with the journal by key **and**
   value. Check point reads and complete scans through different members.
   A matching row count can hide one missing and one duplicate effect.
4. In a separate network partition, keep the former owner reachable from
   a stale client. Attempt a write started before the change and another
   after the new epoch activates. The fenced owner must never confirm a
   stale write. A redirected operation must have at most one effect.
5. Restore the former owner first with an old disk and in a separate run
   with a blank disk. Check catch-up or reseeding, compare the full range
   on every recovered copy, restart again and compare once more.

| Required control | Failure the test must detect |
| --- | --- |
| No fault | Bad key routing, a broken oracle or an empty workload |
| Hide the only covering mirror from recovery | Serving a stale range or promoting without proof. Withhold the range until a covering copy returns. |
| Drop the reply after commit | Treating an uncertain result as a certain rejection or charging twice on retry |
| Omit a known success and alter a value in a copy of the observed output | A checker that accepts missing or changed data |

**Pass condition.** Every acknowledged effect survives exactly once, no
definitively rejected operation appears, and no two owners can confirm
conflicting writes. Explain every uncertain outcome and retain the evidence
for any unresolved operation. Verify availability separately. A test that
rejects all writes cannot pass. If this fails, fix and rerun that case
before starting geographic placement.

## Subsequent PRs in dependency order

| Step | Deliverable | Evidence required to advance |
| --- | --- | --- |
| 2 | Regional provisioning and failure domains | Create, join, drain and replace a member. Verify stable node identity, placement, replica count and recovery after restart. Reject impossible layouts. |
| 3 | Explicit partition placement and routing | Compare keyed reads, scans and mutations with an unpartitioned reference. Exercise list, time-range and hash boundaries, late arrivals and co-located keys. Record exactly which ranges were touched. |
| 4 | Strict cross-region durability | Prove how recovery discovers the committed prefix for every allowed acknowledgement set. Delay remote flush, break the WAN, lose a reply and kill the owner region immediately after success. A local majority alone cannot confirm a strict write. |
| 5 | Safe automatic regional failover | Remove each region in turn. Exercise a stale candidate, an isolated former owner, changing membership and rejoin. A two-region layout must stop when it cannot satisfy policy. A qualified three-region layout must resume under the same guarantee. |
| 6 | Local reads and global aggregation | Demonstrate read-your-writes with a lagging secondary index. Check that a missing region is visible and that a moved range contributes once to a global result. |
| 7 | Placement changes | Move a live partition under load. Abort before cutover and transfer back after cutover. Compare the journal at each epoch. Only then measure advice based on sustained demand, skew and cost. |
| 8 | Offline synchronization | Disconnect, fill, reconnect and replay a single device journal. Crash each side between persistence, acknowledgement and eviction. Verify gap handling and bounded resource use. |
| 9 | Optional gateway custody and peer relay | Repeat step 8 through a gateway. Lose a gateway replica, replay duplicate batches and deliver them out of order. A forwarding peer must never authorize eviction. |

Before enabling strict writes, validate manual recovery along with step 4.
Before enabling automatic failover, prove the recovery and fencing rules
in step 5. Keep each new capability disabled outside its test topology
until its own checks pass. If a step fails, pause rollout and preserve
the most recent proven ownership and durable copies. Never weaken durability
to restore throughput.

## Workload checks

- **Telemetry.** Compare regional windows and a global aggregate with a
  reference data set. Include out-of-order points, overlapping windows,
  unequal sample counts and a disconnected source region.
- **Agent memory.** Write in region A and immediately query in B while its
  index is behind. Measure the wait or forwarding path and verify a lookup
  contacts only the authorized space. Test global usage reports separately.
- **Credits.** With a cap of 100 and grants of 60 and 25, reject a new grant
  of 16. Duplicate a settlement and interrupt a grant return halfway.
  Expire the holder while its final report is missing. Check the cap after
  each transition and ensure a stale holder cannot spend returned rights.
- **Sensors.** Lose the receipt for a committed batch, replay it and send a
  receipt from an old generation. Check that only a valid contiguous receipt
  releases local storage and that cloud data survives local reclamation.

### Size the offline buffer

For a decimal 1 GB device with 20% reserved, the usable budget is 800 MB.
Three 16-bit channels at 1,000 samples per second produce 6,000 bytes per
second. The raw upper bound is about **37 hours** offline. Measure actual
encoded bytes per second, including framing, indexes and journal overhead,
before quoting a capacity.

After 24 hours the raw backlog is 518.4 MB. At 16,000 bytes per second of
durably acknowledged upload while 6,000 new bytes arrive each second,
draining it takes **14.4 hours**. If confirmed throughput never exceeds
ingest, the backlog cannot drain. Exercise that case with reserved space
for progress records and verify the signal when further input must stop.

## Evidence and parallel work

Record the commit, topology, placement and durability policies, seed,
fault timeline, operation outcomes, old and new epochs, durable and applied
positions, recovery time and comparisons after restart. Report p50, p95 and
p99 latency alongside throughput, replication lag and WAN bytes. Compare
the same workload and durability policy under the same network conditions.
A stopped range is an availability result even if its data is intact.

Work on one numbered step at a time. Once its contract is fixed, independent
contributors can own the client oracle, fault harness and code review in
separate worktrees from one recorded base. Give each changed file one owner.
Serialize RedDB test runs and shared lab access. Integrate in dependency
order, repeat the affected checks on the combined commit and attach the
evidence before moving to the next step.
