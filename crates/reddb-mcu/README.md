# reddb-io-mcu

Experimental embedded integration package for RedDB. It composes board-owned byte I/O
with the canonical RedDB SQL/RQL parser, local executor, pager, B-tree, paged
records and `.rdb` layout.

The board supplies a `VfsFile`; `Database<F>` supplies bounded paged SQL with a
one-page cache. Use `query_stream` for histories that cannot be materialized in
RAM. The bounded writer currently admits `CREATE TABLE` and append-only
`INSERT`; streaming plans that require whole-set work such as `ORDER BY` are
rejected before execution. Files with catalog extensions this writer cannot
preserve are rejected before mutation. A same-version canonical server can open
and query the `.rdb` produced by this package.

Stable RedDB releases build the [Nano ESP32 firmware](firmware/nano-esp32/README.md)
for `xtensa-esp32s3-espidf` from its standalone locked workspace. The versioned
`reddb-nano-esp32-<version>.tar.gz` contains the experimental recovery workload.
The host tests and cross-build gate only the firmware upload. Use the
[Web Serial installer](https://docs.reddb.io/guide/nano-esp32/) on a dedicated
test board. Installation replaces the entire flash. The latest committed
full-system emulator receipt covers RedDB 1.33.5 with Espressif `esp-emu` 0.51.0.
The Pico 2 target has no Rust `std`, so it still needs the `no_std + alloc` slice.
Physical flash layout, sparse pieces, wear accounting and power-cut behavior
belong in the concrete board `VfsFile`, never in the SQL engine or `.rdb`
format. Flash adapters must implement `VfsFile::reserve` so capacity exhaustion
is reported before a prepared double-write frame is sealed.

## Offline sensors

Enable `edge-sync` to use `reddb_mcu::edge::Sensor` on a Rust host with
`std`. A sensor owns a journal and sends batches to a RedDB HTTP endpoint.
Existing callers can keep using the `Leaf` alias.
It can keep sampling without a connection. It does not join the voting group.
The application supplies a durable `VfsFile`, a monotonic millisecond clock,
connectivity state and a blocking POST callback with a bounded network timeout.
Run the callback on a task that can wait for the network.

1. Provision a unique tenant, device, stream and generation, the destination
   policy and the final signer's 32-byte Ed25519 public key. Pin the key through
   trusted provisioning. A relay never supplies this trust decision.
2. Open the same journal on each boot. New scoped journals bind the identity
   in both checksummed control blocks. Keep the original file and generation
   across updates. Use a new generation after loss or replacement of a file.
   Never recycle an identity and generation for a different history. Older
   unscoped journals need to finish uploading with their original client.
3. Call `append` to persist each reading before reporting local success. On
   `BufferFull`, pause sampling or retain the rejected sample for retry. Older
   unconfirmed readings stay intact.
4. Call `tick(now_ms, connected, &mut reply, post)` from the device loop.
   Pass the supplied path and body unchanged to the configured server or
   relay with the correct tenant and credentials. Return HTTP status and the
   exact byte count. Reject oversized responses. Use TLS on untrusted links.
   The first connected tick retries immediately. After failure, retries
   back off from 500 ms to 30 seconds. No thread or timer runs inside the leaf.
5. Continue until `Idle`. A verified contiguous receipt advances the durable
   cursor at most through the submitted batch. Only completely covered
   segments return to the free pool. A partially covered segment can repair
   a gap. On `RepairRequired`, restore the receiver's missing prefix from a
   surviving copy before resuming. A permanent HTTP rejection returns
   `Rejected`. Stop automatic retries, check the response and repair the
   receiver or configuration. A gap beyond the receiver's out-of-order
   window can return HTTP 400. Keep the journal intact.

The minimum journal is 16 KiB with two 4 KiB control blocks and two data
segments. Each request holds at most four records and 1,024 bytes of raw
payload in total. Allow additional memory for JSON, base64, the 2,048-byte
reply buffer, cryptography, network buffers and metadata per active segment.
Reuse releases logical space inside the fixed allocation. Physical erase,
wear leveling and truthful sync completion belong to the board's storage
adapter. The example runs on the host. It does not qualify an ESP32 board,
its power-loss behavior or its peak RAM consumption.

### Concurrent capture and forwarding

Use `prepare_upload(now_ms, connected)` to get one owned `Upload`. Release
the sensor lock, POST the supplied path and body, then reacquire the lock
and pass the same upload and response to `finish_upload`. Dropping the upload
cancels that attempt. A fresh attempt resends pending data. Only a receipt
for the prepared stream can advance confirmation, at most through the last
sequence sent. Use `read_pending(after_seq, limit)` to inspect pending data
in pages of at most four readings and 1,024 payload bytes.

An application that accepts traffic from nearby devices can opt in by
calling `sensor.relay()`. Keep the returned adapter outside the capture
lock. Bound input bytes before decoding, authenticate the originating device
and pass its batch and previous hop count (zero for a direct sensor) to
`forward`. The adapter accepts another device in the same tenant and forwards
at most eight hops. It returns the upstream status and bytes to the origin.
The origin verifies the signature with its own pinned key. The relay holds
no durable copy. If the uplink is down, the origin keeps its data and retries.

### Running a sensor server

One server process owns one local stream. Provision the tenant, device,
generation, upstream URL and final signer's public key before going offline.
Use an authenticated HTTP listener and a token scoped to the upstream tenant.
For example, with `CUSTODY_KEY_HEX` and `UPSTREAM_TOKEN` provisioned externally,
start the server with these settings.

```sh
export REDDB_SENSOR_DEVICE=pump-7
export REDDB_SENSOR_STREAM=telemetry
export REDDB_SENSOR_TENANT=default
export REDDB_SENSOR_GENERATION=1
export REDDB_SENSOR_CAPACITY_BYTES=1048576
export REDDB_SENSOR_DESTINATION=replicated_cloud
export REDDB_SENSOR_UPSTREAM_KEY="$CUSTODY_KEY_HEX"
export REDDB_EDGE_UPSTREAM_URL=https://ingest.example.org
export REDDB_EDGE_UPSTREAM_TOKEN="$UPSTREAM_TOKEN"
red server --role sensor --path ./pump.rdb --http-bind 127.0.0.1:8080
```

`REDDB_NODE_ROLE=sensor` also selects this profile. It uses writable local
storage outside cluster membership. Keep `pump.rdb.sensor.rdej` beside the
database across restarts. Include the journal in offline backups. The
database file alone cannot restore pending readings. Never reuse a generation
after losing or rolling back the journal. The journal budget defaults to
1 MiB, in 4 KiB increments from 16 KiB to 1 GiB. This budget excludes the
database, lock file, process memory and network buffers.

Send a JSON object such as `{"event_time_ns":7,"payload":"YWJj"}` to
`POST /v1/edge/streams/pump-7/telemetry/samples?generation=1` with the
usual client credentials. Payloads use standard base64 and decode to at most
1,024 bytes. The server assigns the sequence. HTTP 202 acknowledges local
persistence only. A repeated POST records another reading. Producers needing
retry deduplication should retain their own sequence and use the batch protocol.
On HTTP 507 keep the rejected reading and retry after space becomes available.
GET on the same path returns pending readings, with `after_seq` and `limit`.
GET on the sibling `status` path reports `pending`, `confirmed_seq`, storage
usage and sync state. For `rejected`, `repair_required` or `journal_error`,
preserve the journal and correct the cause before restarting.

Set `REDDB_SENSOR_RELAY=true` to forward other devices in the same tenant
through this sensor. Children send batches with `receipt=required` and keep
their own data until the final receipt verifies. Forwarding uses the
configured upstream token. The sensor has no custody signing key. For
embedded relays, update the next hop before enabling compact responses on
`/relay?receipt=required&compact=1`. Older wrapped responses leave data pending.

### Choosing a destination

The server defaults to `replicated_cloud`. Use `standalone` only when loss
of the single destination disk is an acceptable risk. Select
`redundant_gateway` to accept a durable gateway pair.

| Leaf policy | Server configuration | Required signed proof |
| --- | --- | --- |
| `Standalone` | `REDDB_EDGE_CUSTODY_TIER=cloud` | One durable cloud copy. Loss of that disk can lose data. |
| `ReplicatedCloud` | `REDDB_EDGE_CUSTODY_TIER=replicated_cloud` | At least two durable cloud copies. |
| `RedundantGateway` | `REDDB_EDGE_CUSTODY_TIER=redundant_gateway` | At least two durable gateway copies. The gateway can later drain to replicated cloud. |

For both replicated roles, configure `REDDB_EDGE_GATEWAY_PEERS` with
same-tier peer URLs and `REDDB_EDGE_GATEWAY_MIN_QUORUM` with the desired
minimum (default two). Provision distinct durable disks, independent keys
and authenticated peer links. The coordinator counts distinct signer keys
and attests to persistence. A receipt cannot establish physical separation
of hosts or disks. These are explicitly configured edge peers. Membership
of an ordinary database cluster alone does not establish this policy.

For an intermediate relay use `REDDB_EDGE_CUSTODY_TIER=peer_relay` and
`REDDB_EDGE_UPSTREAM_URL`. The sensor sends
`POST /v1/edge/streams/{device}/{stream}/batches?receipt=required`.
This mode returns the final signed receipt over the relay chain. A buffered
202, an unavailable peer, a gap or a lost reply leaves unconfirmed data
on the sensor. A gateway draining to cloud must also pin the destination
using `REDDB_EDGE_UPSTREAM_CLOUD_KEYS`. Upgrade the cloud replicas first,
then gateways and relays, then sensors. During mixed versions, older peers
that omit replica identity do not count toward quorum. Allow storage for
pending samples while upgrading. Never promote a reclaimed gateway data
file into a cloud copy. Restore the full payloads on a fresh receiver.

Run the host example against a test receiver using its provisioned key.
The final argument is the number of new readings to append. Use zero after
a restart to drain only the existing journal. Supply `REDDB_EDGE_TOKEN` when
the endpoint requires a bearer token.

```sh
cargo run --locked -p reddb-io-mcu --features edge-sync --example edge_leaf -- \
  http://127.0.0.1:8080 pump.rdej pump-1 1 cluster "$PINNED_KEY_HEX" 7
```

## Nano ESP32 cross-check

`reddb-io-mcu` disables the canonical crates' default `full` features while
retaining the shared SQL/RQL, types, catalog codecs, pager, B-tree and record
codecs. Host-only resident storage, process file locks, Rayon, Vault crypto,
serverless/replica planning and deterministic fault injection remain in the
default `full` feature set.

With the `espup` ESP32-S3 toolchain installed, reproduce the library check with:

```text
cargo +esp check -Z build-std=std,panic_abort -p reddb-io-mcu --lib --target xtensa-esp32s3-espidf
```

The standalone project in `firmware/nano-esp32` mounts FAT over ESP-IDF wear
levelling, preallocates a 12,378,112-byte file, and wraps it in
`FixedCapacityFile`. The adapter changes physical allocation semantics only;
the shared pager, catalog, SQL executor and `.rdb` bytes remain unchanged.

The latest dual-core emulator receipt ingests 16,384 measurements, injects a
one-shot CPU reset during the third file write of the next SQL transaction, recovers
exactly 16,384 rows, continues to 43,200, and streams the complete history. A
second process boot opens `state=Existing` and queries the same 43,200 rows
without reinsertion or gateway. The ESP-IDF allocator prefers PSRAM for general
heap allocations; every measured phase enforces at least 32 KiB of internal
heap and 512 KiB of PSRAM headroom. The observed minima were 79,824 internal
bytes and 8,224,572 PSRAM bytes on upstream `main` commit `65863978d`.
Physical Nano ESP32 execution and electrical power-cut testing remain separate
qualification boundaries.

## Host flash-model qualification

The opt-in `host-flash-model` feature models 4 KiB erase blocks, 256-byte program units, sparse zero
blocks, capacity reservation, sync durability and power cycles entirely below
`VfsFile`. The SQL capacity test fills each board profile, retries the final
range one row at a time, power-cycles, and streams every acknowledged row.

| Profile | Rows | Logical `.rdb` | Physical bytes | Usable capacity |
| --- | ---: | ---: | ---: | ---: |
| Raspberry Pi Pico 2 | 15,413 | 4,194,304 | 2,596,864 | 2,621,440 |
| Arduino Nano ESP32 | 77,981 | 17,170,432 | 12,337,152 | 12,378,112 |

These are deterministic host-model receipts, not instruction-set emulator or
physical-board claims. The separate Nano firmware receipt covers the concrete
FAT/wear-levelling adapter in an instruction-set emulator; physical power-cut
behavior still requires hardware qualification.
