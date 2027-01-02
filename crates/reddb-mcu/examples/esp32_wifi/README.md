# RedDB over ESP-WIFI-MESH or ESP-NOW

Copy this component into `components/esp32_wifi` in an **ESP-IDF 5.5.4**
board project. Select `idf.py set-target esp32`, add `esp32_wifi` to the
calling component's dependencies and run `idf.py build` after integration.
Use one mode, one pinned peer and one worker per board. The board starts
NVS, networking, the default event loop and Wi-Fi. Read the local station
MAC before starting mesh. Provision the remote station MAC independently.

## Board setup

- **Mesh** — Follow Espressif's [internal communication example](https://github.com/espressif/esp-idf/tree/v5.5.4/examples/mesh/internal_communication).
  Use the same mesh ID, router, channel and protected mesh AP settings.
  Before `esp_mesh_start()`, set at least four layers, call
  `esp_mesh_fix_root(true)` on all boards and designate the gateway with
  `esp_mesh_set_type(MESH_ROOT)`. Leave the other nodes self-organizing.
  Reserve `esp_mesh_send` and `esp_mesh_recv` for this component at both ends.
  Set `mode = REDDB_WIFI_MESH` and MTU **20–1200**. Binary unicast uses
  [`MESH_TOS_DEF`](https://github.com/espressif/esp-idf/blob/v5.5.4/components/esp_wifi/include/esp_mesh.h)
  because P2P retransmission can block even with `MESH_DATA_NONBLOCK`.
  A successful send means local submission.
- **ESP-NOW** — For a direct link, start both stations on one channel,
  call [`esp_now_init`](https://docs.espressif.com/projects/esp-idf/en/v5.5.4/esp32/api-reference/network/esp_now.html),
  set a private PMK and add the reciprocal encrypted peer with
  `esp_now_add_peer`, `WIFI_IF_STA` and matching LMK. Reserve both callbacks
  and all sends for the component. Run the worker at lower priority on
  the Wi-Fi task's core. Set `mode = REDDB_WIFI_NOW` and MTU
  **20–249**. This excludes a v1 receiver's possible 250-byte truncated
  prefix. The ten-frame queue drops new arrivals when full. A timed-out
  send blocks further submissions until its MAC callback arrives, even
  across session changes. Reboot if the callback never arrives.

## Rust integration

Enable the `edge-sync` feature on the `reddb-io-mcu` dependency. The Rust
application needs `std` and a working OS random source. Include [link.rs](link.rs)
as a module and link the C component. On the board, include `reddb_wifi.h`
and require `reddb_wifi_init(mode, local, peer, mtu)` to succeed once. When
the route or peer is ready, run this on one worker outside SDK callbacks.

```rust
use reddb_mcu::transport::Transport;

let radio = unsafe { link::link()? };
let mut transport = Transport::new(radio, key, mtu, timeout)?;
```

Keep the stack running and the peer configuration unchanged. Use the same
MTU and a private, nonzero 32-byte link key at both ends. Dropping the Rust
handle calls `reddb_wifi_close(session)`, so the worker can reopen without
reinitializing the component. Closing an obsolete handle leaves a newer
session intact.

The sensor's `sync` shares one request deadline across all outbound fragments
and the reply. Each C datagram send or receive caps its own remaining wait
at 60 seconds and rounds down to whole ticks. Zero ticks do no I/O. A short
buffer discards the whole packet.

At the gateway, `serve_once` calls your HTTP client synchronously. Give the
client an overall timeout covering DNS, connection, TLS, upload and response
reads. Leave time to send the reply and limit the body to the supplied
buffer. The radio timeout cannot interrupt a blocked HTTP callback. Only a
verified final RedDB receipt permits eviction. MAC filtering alone cannot
authenticate data.

## Four-board reconnect check

First test the fixed root and sensor on physical boards. This adapter sends
to an explicit station MAC with `MESH_DATA_P2P` in both directions.
[ESP-IDF's `esp_mesh_send` guidance](https://docs.espressif.com/projects/esp-idf/en/v5.5.4/esp32/api-reference/network/esp-wifi-mesh.html#_CPPv413esp_mesh_sendPK11mesh_addr_tPK11mesh_data_tiA_K10mesh_opt_ti)
describes a null destination for the root and separate routing flags for
traffic to and from it. The host check cannot establish whether explicit
unicast works on that route. Check the source MAC and receive flags at both
ends. The adapter rejects `MESH_DATA_FROMDS`. Confirm a complete request
and receipt before adding relays.

Arrange **90 m sensor → 60 m relay → 30 m relay → 0 m gateway**.
Pin 90 and 0 to each other. Use ESP-WIFI-MESH for forwarding through
60 and 30. ESP-NOW alone supports only a direct link in this example.
Verify the actual parent BSSIDs and layers 4 → 3 → 2 → 1 under controlled
RF conditions. Distances alone cannot force that route. Start the gateway
worker first and sync a journaled batch.

Power off 60 during the next transfer. On parent disconnect, loss of the
peer route or ESP-NOW peer removal, call `reddb_wifi_reset()` from the
board event handler and stop using the old transport. Let the worker finish
any outstanding call before reopening. Reset cannot recall a packet already
submitted to the SDK. Verify the journal survives loss of the route.
Allow 90 to reparent to 30 if reachable, otherwise restore 60.
Once connected, create a fresh link and retry the pending batch. Opening
discards queued frames and can fail if the mesh backlog persists after
32 reads. Retry with backoff. Verify the final receipt and check for gaps
and duplicates at the gateway.

## Host check

```sh
python3 host/check.py "$IDF_PATH/components/esp_wifi/include"
```

This uses a C11 compiler (`CC`, default `cc`) and the pinned SDK's
`esp_mesh.h`, `esp_now.h` and `esp_wifi_types_generic.h`. Radio calls,
platform dependencies, queues and ticks are simulated at 100 and 1000 Hz.
The check does not build firmware or exercise RF routing.
