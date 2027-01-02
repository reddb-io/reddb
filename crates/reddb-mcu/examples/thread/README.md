# Sensor sync over Thread IPv6

Use the [UDP example](../edge_datagram.rs) on devices where the Thread stack
exposes IPv6 sockets to Rust `std`. The sensor also needs a writable journal
and an OS random source. The gateway needs a route to the HTTPS receiver.
The platform handles Thread commissioning, attachment and routing.

## Configure a pair

1. Attach both devices to the same Thread partition. Find each device's
   [mesh-local EID](https://openthread.io/guides/thread-primer/ipv6-addressing).
   Use these stable application addresses for an on-mesh pair. Routing
   locators can change when a device changes parent. If the gateway is
   outside the mesh, use IPv6 addresses reachable in both directions
   through a configured border router.
2. Follow the [build and provisioning instructions](../../TRANSPORTS.md#try-udp-with-one-sensor).
   Set the same per-pair `REDDB_EDGE_LINK_KEY` on both devices,
   `REDDB_SENSOR_UPSTREAM_KEY` on the sensor and `REDDB_EDGE_TOKEN` on the
   gateway. Keep the Thread network credentials separate.
3. Replace the example IPv6 addresses and HTTPS origin below. Use the same
   tenant, device, stream, generation and packet limit at both ends.
   Allow UDP between the selected addresses and ports. Start the gateway
   first.

```sh
./edge_datagram gateway '[fd12:3456:789a:1::10]:7201' '[fd12:3456:789a:1::20]:7202' \
  64 default pump telemetry 1 https://ingest.example.org
```

On the sensor, append a sample and send it.

```sh
./edge_datagram sensor '[fd12:3456:789a:1::20]:7202' '[fd12:3456:789a:1::10]:7201' \
  64 default pump telemetry 1 ./pump.bin cluster vibration-1
```

Here `64` limits each UDP payload, including the RedDB fragment header.
Leave the interface MTU unchanged. Measure actual 6LoWPAN fragmentation,
latency and loss on your route before choosing a production value.

A confirmed upload ends with `Idle pending=0`. On a transport retry, wait
for the reported backoff and restore connectivity. Reuse the same journal
and omit the sample to resend the pending sequence.

```sh
./edge_datagram sensor '[fd12:3456:789a:1::20]:7202' '[fd12:3456:789a:1::10]:7201' \
  64 default pump telemetry 1 ./pump.bin cluster
```

## Check recovery on a host

```sh
cargo test --locked -p reddb-io-mcu --features edge-sync --test edge_leaf \
  datagrams::radio_profiles::thread_ipv6_small_mtu_replays_after_a_partial_receipt -- --nocapture
```

The test uses connected IPv6 loopback sockets with a 64-byte application
limit. It simulates a lost route after the first reply fragment, reopens
the journal and checks that only a complete signed receipt releases both
samples. It reports when IPv6 loopback is unavailable. Thread attachment,
mesh routing and over-the-air performance require a device test.
