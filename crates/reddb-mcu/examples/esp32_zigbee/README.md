# ESP32-C6 Zigbee APS adapter

This optional ESP-IDF component sends one opaque RedDB fragment per unicast
[APS data request](https://github.com/espressif/esp-zigbee-sdk/blob/7eff0fbe19bcf2acd112ba0b5f080530efc49626/components/esp-zigbee-lib/include/ezbee/aps.h).
It requests an APS acknowledgement and leaves APS fragmentation disabled.
Only RedDB's verified final receipt can release journal space.

1. Copy this directory to `components/esp32_zigbee` in a board project using
   [ESP-IDF 5.5.4](https://github.com/espressif/esp-zigbee-sdk/tree/7eff0fbe19bcf2acd112ba0b5f080530efc49626#supported-esp-idf-versions)
   and [esp-zigbee-lib 2.0.3](https://components.espressif.com/components/espressif/esp-zigbee-lib/versions/2.0.3).
   Run `idf.py set-target esp32c6`. In `idf.py menuconfig`, enable Zigbee,
   the native radio and the board's device role. Leave SDK 1.x compatibility
   off. Run `idf.py build` after integrating the calls below.
2. The board initializes the stack, registers the endpoint, commissions a
   secured network and maintains the peer's address mapping. Authenticate the
   peer separately. An EUI-64 lookup filters addresses but cannot prove identity.
   Reserve both global APS callbacks and a dedicated profile/cluster/endpoint
   tuple for this component.
3. Include `reddb_zigbee.h`. Call `reddb_zigbee_init(&config)` once from a
   Zigbee callback or under the stack lock after initialization, before
   starting the worker. Require a true result. Supply the peer EUI-64 in
   SDK little-endian byte order, endpoints 1–240 reversed on the other board,
   matching nonzero profile and matching cluster. Set `max_payload` on both
   boards and the Rust transport MTU to the same value in **20–127 bytes**.
   Measure the unfragmented ASDU capacity after routing and security overhead
   and stay within it. The 127-byte storage limit is only an upper bound.
4. From **one worker task** outside the Zigbee callbacks and lock, have the
   Rust callbacks call `reddb_zigbee_send(bytes, length, timeout_ms)` and
   `reddb_zigbee_receive(out, capacity, timeout_ms)`. Pass the remaining
   transport time on every call in whole milliseconds, capped at `UINT32_MAX`
   before converting to `uint32_t`. Return values are the complete byte count,
   zero on timeout or a negative error. Require the exact send length.

The adapter rounds each budget down to whole FreeRTOS ticks and caps it at
`portMAX_DELAY - 1`. A zero or sub-tick budget returns a timeout without
submitting a request or consuming a frame. The lock, submission and APS
confirmation share one send budget. If the budget expires while acquiring the
lock, the adapter releases it without submitting. Receive waits once.

There is one transmit slot. If a submitted request times out, the adapter
retains its copy until the matching confirmation arrives. If it never arrives,
reset the board before retrying. A full four-frame receive queue drops the newest frame.
A short output buffer discards the entire frame and returns an error without
copying a prefix. The RedDB decoder must validate fragment contents and lengths.

## Rust binding

Include [link.rs](link.rs) as a module and pass its `link()` result to
`Transport::new`. The unsafe constructor requires successful C initialization,
exclusive use by a single worker outside the Zigbee stack task and a running
stack for the lifetime of that worker. Do not create a second handle. The
binding maps a short send or a timeout to an I/O failure.

## Host check

Set `ZB` to the extracted 2.0.3 component directory containing `include/`.
From this directory, run the following with a C11 compiler. The test uses
the SDK's APS, network and commissioning headers with simulated time,
events, locks and queues. It does not exercise a radio.

```sh
for hz in 100 1000; do
  cc -std=c11 -Wall -Wextra -Werror -DconfigTICK_RATE_HZ="$hz" \
    -I. -Ihost -isystem "$ZB/include" reddb_zigbee.c host/test.c -o zigbee-test || exit 1
  ./zigbee-test || exit 1
done
```
