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
   boards and in the RedDB transport to the measured unfragmented ASDU budget
   after routing and security overhead. The 127-byte storage ceiling includes
   no allowance for that overhead. Set `timeout_ticks` to a positive FreeRTOS
   tick count below `portMAX_DELAY`.
4. From **one worker task** outside the Zigbee callbacks and lock, call
   `reddb_zigbee_send(bytes, length)` and `reddb_zigbee_receive(out, capacity)`.
   Return values are the complete byte count, zero on timeout or a negative
   error. Require the exact send length. Each lock or queue wait has its own
   timeout. The worker must keep the transport attempt bounded.

There is one transmit slot. After a timeout the adapter retains its copy
until the matching confirmation arrives. If it never arrives, reset the board
before retrying. A full four-frame receive queue drops the newest frame.
A short output buffer discards the entire frame and returns an error without
copying a prefix. The RedDB decoder must validate fragment contents and lengths.

## Host check

Set `ZB` to the extracted 2.0.3 component directory containing `include/`.
From this directory, run the following with a C11 compiler. The test uses
the SDK's APS, network and commissioning headers with simulated events,
locks and queues. It does not exercise a radio.

```sh
cc -std=c11 -Wall -Wextra -Werror -I. -Ihost -isystem "$ZB/include" \
  reddb_zigbee.c host/test.c -o zigbee-test
./zigbee-test
```
