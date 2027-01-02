# One UDP gateway for multiple sensors

Run the gateway on a host with IP connectivity to the sensors over
Ethernet, Wi-Fi or another routed IP link. Sensors keep using the
[existing datagram transport](../../TRANSPORTS.md). The gateway binds
one UDP socket and sends replies from that same socket. No discovery or
address learning is involved.

## Build and provision

From the repository root, build the example with the optional feature.

```sh
cargo build --locked -p reddb-io-mcu --features edge-sync --example edge_datagram
```

The commands below assume the default Cargo target directory. Use the
corresponding executable in `$CARGO_TARGET_DIR/debug/examples` if set.

Create `peers.txt` on the gateway. Each nonempty, non-comment line has
seven whitespace-separated fields. Start comment lines with `#`.

```text
# SOURCE_SOCKET_ADDR MTU TENANT DEVICE STREAM GENERATION KEY_ENV
127.0.0.1:7202 512 default pump-1 telemetry 1 LINK_A
127.0.0.1:7203 128 default pump-2 pressure  1 LINK_B
```

- Use each sensor's exact source IP and port as observed at the gateway.
  Use a stable port, including any NAT mapping. For IPv6, use bracketed
  addresses such as `[::1]:7202` and an IPv6 bind address. All entries must
  match the gateway's address family.
- Choose an application MTU from 20 through 1,200 bytes. The sensor and
  its entry must agree. Each source, full stream identity (tenant, device,
  stream and generation) and link key must be unique.
- Provision `LINK_A` and `LINK_B` on the gateway with distinct random
  32-byte keys encoded as 64 hex digits. Use environment variable names
  in the file. Keep key values out of the file, command line and logs.
  Provision only the matching key as `REDDB_EDGE_LINK_KEY` on each sensor.
- Set `REDDB_SENSOR_UPSTREAM_KEY` on each sensor to the final receipt
  signer's Ed25519 public key in 64 hex digits. The gateway forwards
  receipts and needs no signing key.
- Set `REDDB_EDGE_TOKEN` on the gateway to a bearer token scoped to the
  configured streams. The example uses a single upstream origin and
  token. The origin must use HTTPS, except for literal HTTP loopback
  (`127.0.0.1` or `[::1]`) where the token is optional. Credentials in
  the URL, path prefixes, queries, fragments and redirects are disallowed.

## Run

```text
edge_datagram gateway-many BIND URL PEERS_FILE [--stop-on-stdin]
edge_datagram sensor BIND PEER MTU TENANT DEVICE STREAM GENERATION JOURNAL DESTINATION [SAMPLE]
edge_datagram gateway BIND PEER MTU TENANT DEVICE STREAM GENERATION URL
```

For a local trial, start a standalone RedDB receiver on HTTP loopback
port 8080 with signed custody enabled. Start the gateway in one shell.

```sh
target/debug/examples/edge_datagram gateway-many 127.0.0.1:7201 http://127.0.0.1:8080 peers.txt --stop-on-stdin
```

Run each sensor in its own provisioned shell. Both send to port 7201.
Use separate journals and keep the identity, generation, signer and
destination stable for each journal.

```sh
target/debug/examples/edge_datagram sensor 127.0.0.1:7202 127.0.0.1:7201 512 default pump-1 telemetry 1 ./pump-1.bin standalone sample-a
```

```sh
target/debug/examples/edge_datagram sensor 127.0.0.1:7203 127.0.0.1:7201 128 default pump-2 pressure 1 ./pump-2.bin standalone sample-b
```

For a replicated cloud receiver, use `cluster` for two durable cloud
copies. Use `gateway` for two durable gateway copies. The `standalone`
policy accepts one durable cloud copy. Only a valid signed receipt that
meets the sensor's policy permits reclamation. A queued response, lost
packet or failed upstream call leaves the sample in the journal. After
the indicated backoff, retry the same command **without** the sample
argument to avoid appending it twice. A successful drain prints
`Idle pending=0`.

With `--stop-on-stdin`, press Enter or close stdin to stop accepting
traffic and join the workers. Omit the flag for an unattended service
whose stdin is closed. Restart to load new bindings.

## Limits and embedding

The gateway reads at most 64 KiB of configuration and accepts 1 to 32
peers. It starts one worker per provisioned peer. Unknown sources get no
queue or assembly state. Each queue holds at most
`2 * ceil(2048 / (MTU - 9))` packets. A full queue drops incoming packets
for that peer. Each worker passes complete authenticated requests for its
pinned stream to the upstream. HTTP has an eight-second timeout, a
2,048-byte reply limit and no redirects. The exchange timeout is 15
seconds. As with a single peer, the receiver must deduplicate retries by
stream, generation and sequence.

In a host application, use `reddb_mcu::transport::UdpPeer::new(source,
identity, key, mtu)` for each sensor, then call
`UdpGateway::bind(bind_addr, peers, timeout)` and
`gateway.serve_until(&stop, post)`. The callback receives the pinned
`&StreamIdentity`, request path, JSON bytes and mutable reply buffer.
Return `io::Result<(u16, usize)>` with the HTTP status and exact reply
length. The callback must support concurrent calls and enforce its own
timeout. Set the shared `AtomicBool` to true to stop. The dispatcher
checks it between datagrams and polls every 50 ms when idle. Shutdown
closes the queues and waits for in-flight callbacks to return.
