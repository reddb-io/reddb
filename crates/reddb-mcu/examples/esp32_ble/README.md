# RedDB sensor over Bluetooth LE

This optional ESP-IDF component adds one GATT service to an existing NimBLE
peripheral. It carries opaque binary fragments. The application owns the radio
lifecycle, pairing, bounded queues, Rust callbacks and RedDB transfer state.
Adding this directory to the tree leaves the Nano firmware unchanged.

## Gateway contract

| UUID | Operation |
| --- | --- |
| `1681b100-3c9b-4e89-a487-7cfd328a8127` | Discover this primary service. |
| `1681b101-3c9b-4e89-a487-7cfd328a8127` | Sensor to gateway. Enable notifications by writing `01 00` to its CCCD (0x2902). |
| `1681b102-3c9b-4e89-a487-7cfd328a8127` | Gateway to sensor. Use Write Request and wait for Write Response. |

Authenticate and encrypt the bonded connection **before** subscribing.
Use one nonempty datagram per notification or write, including any RedDB
fragment header. Preserve every byte. Both directions accept up to
`min(ATT_MTU - 3, 512)` bytes, including 20 at the default MTU of 23 and
244 at MTU 247. Avoid long writes, write commands and concatenating fragments.
On ATT error 0x11, retry the same fragment later with bounded backoff.
An ATT success or accepted notification provides no custody proof. Keep the
journal pending until RedDB verifies the final receipt.

## Sensor integration

Use [ESP-IDF v5.4.2](https://docs.espressif.com/projects/esp-idf/en/v5.4.2/esp32s3/api-reference/bluetooth/nimble/index.html)
with its [esp-nimble submodule at 0225775](https://github.com/espressif/esp-nimble/tree/0225775e49669cd4f070400908f73718bddce83b).
Add this directory to `EXTRA_COMPONENT_DIRS` before including `project.cmake`
and depend on `esp32_ble` from the calling component. Enable Bluetooth,
NimBLE, peripheral, GATT server, security, Secure Connections and NVS bond
persistence. Set `CONFIG_BT_NIMBLE_EATT_CHAN_NUM=0` for the fixed ATT bearer.
For a dedicated sensor set `CONFIG_BT_NIMBLE_MAX_CONNECTIONS=1`.

The pinned [ATT server](https://github.com/espressif/esp-nimble/blob/0225775e49669cd4f070400908f73718bddce83b/nimble/host/src/ble_att_svr.c)
can deliver commands and assembled queued writes through the same access
callback as a Write Request. To enforce Write Request only, add these
[NimBLE overrides](https://github.com/espressif/esp-idf/blob/v5.4.2/components/bt/host/nimble/port/include/esp_nimble_cfg.h)
after `project(...)` in a dedicated sensor build. They affect every service
on that host.

```cmake
idf_component_get_property(bt_lib bt COMPONENT_LIB)
target_compile_definitions(${bt_lib} PRIVATE
    MYNEWT_VAL_BLE_ATT_SVR_WRITE_NO_RSP=0
    MYNEWT_VAL_BLE_ATT_SVR_SIGNED_WRITE=0
    MYNEWT_VAL_BLE_ATT_SVR_QUEUED_WRITE=0)
```

1. Follow Espressif's [peripheral startup sequence](https://github.com/espressif/esp-idf/blob/v5.4.2/examples/bluetooth/nimble/bleprph/main/main.c).
   Initialize NVS, NimBLE and the GAP and GATT services. Configure the bond
   store, authenticated pairing with MITM protection and suitable I/O or
   out-of-band provisioning. Reject automatic bond replacement. Just Works
   cannot satisfy the authentication check.
2. Before starting the host, call `reddb_ble_register(authorize, receive, context)`
   once and abort startup on nonzero status. Keep the context alive. Advertise
   from the board's sync callback and restart advertising after disconnect.
   Call `reddb_ble_reset()` from the board's host reset callback and on revocation.
   The component registers its own GAP listener.
3. Run all subsequent adapter calls on the NimBLE host task. Post work from
   other tasks with `ble_npl_eventq_put(nimble_port_get_dflt_eventq(), event)`.
   Keep both callbacks nonblocking and nonreentrant. The authorization callback
   compares the resolved identity type and six bytes in NimBLE order with a
   provisioned gateway. Require its trusted bond. The adapter checks encryption,
   authentication, bonding and authorization at subscription and on each transfer.
4. Poll `reddb_ble_payload_limit(&session)` before fragmenting. Zero means offline.
   A subscription accepted on a secure link starts a new nonzero local session.
   A restored CCCD also works. If a subscription preceded security, disable and
   re-enable it after securing the link. Discard queued work and partial messages
   when the session changes or goes offline, even if the connection handle repeats.
5. Call `reddb_ble_send(session, data, len)` once per outgoing fragment. Zero
   means NimBLE accepted a copy. On `BLE_HS_ENOMEM`, `BLE_HS_EBUSY` or
   `BLE_HS_EAGAIN`, retain the fragment and retry later in the same session.
   Stop the attempt on other errors. There is no adapter transmit queue.
6. In `receive(session, data, len, context)`, copy the borrowed bytes and session
   into a bounded queue before returning true. Return false without consuming
   the fragment when full. Allow 512 bytes of host stack for the receive buffer
   in addition to the call chain. Process the copy on the sensor task.

### Rust handoff

Include [link.rs](link.rs) in the board application. Call `pair(session, mtu)`
once per secure subscription with the same fixed payload limit as the gateway.
Pass the returned link to `Transport::new` on the sensor worker. Keep its
`Host` on the NimBLE task. From the receive callback pass the borrowed slice
to `host.receive(session, packet)` and return its boolean result. Schedule
`host.pump` on the NimBLE task often enough to meet the worker deadline.
Its closure calls `reddb_ble_send(session, bytes, len)` and translates zero
to `Ok(())` and other statuses to an I/O error. It handles one notification
per call. A failed notification leaves the batch pending. The handoff holds
at most one outbound and four inbound fragments. Drop the pair on disconnect,
revocation or renegotiation below the selected MTU. Recreate the transport
for the new session, retaining the original sensor journal.

## Host check

With a C compiler and BSD `sys/queue.h`, run from this directory against the
pinned submodule. The two defines supply ESP-specific declarations missing
from its dummy host port. The test doubles emulate the stack and exercise the
registered callbacks. Pairing, radio delivery and board resource limits still
need a two-device test.

```sh
n="$IDF_PATH/components/bt/host/nimble/nimble"
cc -std=gnu11 -Wall -Wextra -Werror -O2 -Desp_err_t=int -DMYNEWT_VAL_BLE_GATT_CSFC_SIZE=1 \
  -isystem "$n/nimble/host/include" -isystem "$n/nimble/include" \
  -isystem "$n/porting/nimble/include" -isystem "$n/porting/npl/dummy/include" \
  -isystem "$n/nimble/transport/include" reddb_ble.c host_test.c -o /tmp/reddb-ble-test
/tmp/reddb-ble-test
```
