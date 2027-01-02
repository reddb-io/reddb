# Offline sensor packet links

A sensor writes to its local journal before it tries the network. The
optional `edge-sync` feature lets it send the same batch through a packet
link to a gateway. The gateway turns the batch into the existing RedDB HTTP
request. Only the sensor, using its pinned destination key, decides when
to free space. A radio acknowledgement, a successful UDP send and a relay's
HTTP 202 all leave the journal intact.

## Choose a link

| Network | Sensor and gateway integration | Packet limit |
| --- | --- | --- |
| Ethernet | Connected UDP socket on the configured IP interface | Up to 1,200 bytes |
| Wi-Fi mesh with IP | Connected UDP socket after the network provides a route | Up to 1,200 bytes |
| [ESP-WIFI-MESH](examples/esp32_wifi/README.md) | ESP-IDF binary unicast over a mesh route to a fixed peer | 20 to 1,200 bytes |
| [ESP-NOW](examples/esp32_wifi/README.md) | Direct encrypted unicast between paired stations | 20 to 249 bytes |
| [Thread](examples/thread/README.md) | Connected IPv6 UDP socket on an attached Thread device | Choose an MTU that limits lower-layer fragmentation |
| [Bluetooth LE](examples/esp32_ble/README.md) | Bonded NimBLE peripheral and GATT central. Notifications up, Write Requests down | 20 to 512 bytes, capped at ATT MTU minus three |
| [Zigbee](examples/esp32_zigbee/README.md) | ESP32-C6, paired unicast APS endpoints | 20 to 127 bytes, capped at the usable ASDU size |
| [LoRa](examples/lora/README.md) | SX1262 with RadioLib and an application airtime policy | 20 to 255 bytes, subject to the radio settings |

Use the same fixed application MTU at both ends for the entire session.
Board firmware owns radio initialization, commissioning, scheduling, power
management and routing. The Rust transport needs `std`, a monotonic clock
and a working OS random source. There is no raw Ethernet driver, Wi-Fi
mesh commissioning service, Thread border router or LoRaWAN stack here. The C/C++
components and Rust bindings are optional examples. The standard Nano
firmware does not enable them.

## Try UDP with one sensor

Build the [example](examples/edge_datagram.rs) from the repository root.

```sh
cargo build --locked -p reddb-io-mcu --features edge-sync --example edge_datagram
```

Provision a unique random 32-byte link key for this device and gateway
through a trusted channel. Set `REDDB_EDGE_LINK_KEY` to its 64 hex digits
in both processes. Never reuse a key across peers. Separately, set
`REDDB_SENSOR_UPSTREAM_KEY` on the sensor to the 64 hex digits of the
final receipt signer's Ed25519 public key. Only the gateway needs an HTTP
token. Set `REDDB_EDGE_TOKEN` to a bearer token scoped to the tenant.
Keep credentials out of command lines and logs.

Start the gateway with a RedDB receiver or a relay that accepts this
stream. Use an HTTPS origin. For a disposable local receiver, HTTP is
allowed on the literal loopback addresses only.

```sh
target/debug/examples/edge_datagram gateway 127.0.0.1:7201 127.0.0.1:7202 \
  1200 default pump telemetry 1 https://ingest.example.org
```

In a second shell, reverse the socket addresses. The arguments after the MTU
are tenant, device, stream, generation, journal path and destination policy.
The final optional argument appends one sample. Omit it to retry or inspect
a previously opened journal.

```sh
target/debug/examples/edge_datagram sensor 127.0.0.1:7202 127.0.0.1:7201 \
  1200 default pump telemetry 1 ./pump.bin cluster vibration-1
target/debug/examples/edge_datagram sensor 127.0.0.1:7202 127.0.0.1:7201 \
  1200 default pump telemetry 1 ./pump.bin cluster
```

The example locks the 64 KiB journal for one writer. Keep its identity,
generation, signer and policy stable. `cluster` requires two durable cloud
copies and `gateway` requires two durable gateway copies. Select `standalone`
only for a single database where one durable cloud copy is sufficient.
Never lower the policy just to clear a backlog. On a nonzero exit inspect
the reason. For a retry, wait at least the indicated delay and run again
without a new sample. On rejection or a missing reclaimed prefix, fix the
receiver before resuming. Keep the journal.

## Capture at 100 Hz with multiple sensors

Follow the [multi-sensor guide](examples/edge_datagram/README.md) to provision
the gateway, one stable source address and a distinct key per sensor. Use
one gateway port for up to 32 streams. To exercise the first entry in that
guide, set the two sensor keys as above and run the following commands.
Choose a fresh journal for this example.

```sh
cargo build --locked -p reddb-io-mcu --features edge-sync --example edge_capture
target/debug/examples/edge_capture 127.0.0.1:7202 127.0.0.1:7201 \
  512 default pump-1 telemetry 1 ./pump-1.capture cluster 1000
```

The [host example](examples/edge_capture.rs) generates 32 synthetic bytes
every 10 ms. A bounded channel holds up to 32 readings in RAM. The sampler
never waits for a disk flush or a packet. A full channel drops the **new**
reading, counts it and fails the run. Power loss before the journal append
can also lose buffered readings. Use hardware buffering or apply backpressure
at the source if that is unacceptable. A successful append is durable.

The writer uses a 1 MiB journal. A separate worker calls
`Transport::sync_shared`, releasing the journal lock during the exchange.
It sends up to four readings per batch with the existing binary format
and drains the last partial batch after capture. On disconnect the sensor
backs off and keeps sampling. It stops starting exchanges 20 seconds after
the writer finishes. An outstanding exchange can take another 10 seconds.
For a nonempty journal, rerun with the same arguments and a final count
of `0` to drain without generating readings. Use 0 to 6,000 readings per run.
Keep the same keys, identity, destination policy and journal across restarts.
Capture can start before the network interface is available. After a
persistence I/O error, stop and reopen the journal before appending,
reading pending data or resuming a transfer. An interrupted flush has an
uncertain outcome. Reconcile recovered sequences before resubmitting data.

`durable_us` measures scheduled sample time through local durable append
in microseconds, including scheduling delay and queueing. The p50, p99 and
p999 (99.9th percentile) use nearest ranks over persisted readings only.
`elapsed_ms` includes network drain. Compare `requested`, `persisted` and
`dropped` for this run. `pending` and `confirmed` describe the whole
journal, including prior runs. Cross-check sequence numbers and payloads
at the receiver before treating a run as lossless. This is a host test,
not a hard real-time or physical network guarantee.

## Connect a board

Use one `Transport` per peer. Give `Transport::new` the connected `UdpLink`
or a board link, pair key, MTU and timeout. A board can implement `Datagram`
directly or supply two callbacks to `Radio::new`. Each call consumes or
produces exactly one packet. Respect the remaining time, reject truncation,
and report a timeout or a full queue as an I/O error. Purge abandoned
transmit slots on failure. Never run a blocking exchange on the radio task.

On the sensor worker, call `transport.sync(&mut sensor, now_ms, connected,
&mut reply)` with a `MAX_REPLY_BYTES` buffer. Act on the same progress
values as [HTTP upload](README.md#offline-sensors). On a zero-delay retry
after a 202, continue with the next batch in the same session. At the end
of the pass, retry the oldest unconfirmed batch after backoff. A restart
also starts at the oldest unconfirmed sample.

On the receiving worker, call `transport.serve_once(&expected_stream, post)`.
Pin the expected tenant, device, stream and generation from provisioning.
Forward the supplied path and JSON bytes to the configured HTTPS origin
with tenant credentials. Return the status and exact reply length. Give
the HTTP callback its own timeout shorter than the sender's exchange budget.
The example uses eight seconds for HTTP and fifteen for the sensor. Size
these for actual airtime and forwarding latency. A delayed response can
require another upload of the same sequence. The receiver must deduplicate
by stream, generation and sequence. Each worker bridges one peer. Additional
relay hops use the existing RedDB relay service.

## Packet and memory limits

The sensor serializes a binary RedDB sync batch with up to four samples
and 1,024 raw payload bytes. The gateway returns a status and, for HTTP
200, a binary custody receipt. AES-256-GCM authenticates the entire message
before delivery. A fresh random nonce identifies each attempt. Direction
and the full request nonce bind the reply to that attempt. An authenticated
request can still be delivered again, so keep normal RedDB idempotency.

Each packet has a nine-byte header carrying direction, a four-byte request
identifier, total envelope length and byte offset. The short identifier
only groups fragments. The envelope holds at most 2,048 bytes including
a 12-byte nonce and a 16-byte tag. The gateway can track two partial
requests so a stale fragment can overlap a retry. Budget additional RAM
for the packet buffer, receipt, cipher, decoding, journal and board queues.
Loss or timeout retries a batch. Duplicate and reordered fragments are
allowed. Conflicting fragments fail the attempt.

At 100 Hz, one channel produces 100 readings per second. Four readings per
batch already need at least 25 successful exchanges per second at steady
state. Measure the actual journal latency, queue depth, packet loss, airtime
and recovery rate before sizing the offline window. Use a local collector
where a radio cannot sustain the stream. Host tests do not establish a
10 ms deadline, RF range, flash endurance or power-loss behavior on a board.
