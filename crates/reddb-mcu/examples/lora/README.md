# RedDB fragments over point-to-point LoRa

Use one external SX1262 per peer. Each raw LoRa payload carries one opaque
RedDB datagram fragment in either direction. There is no LoRaWAN support.
The application handles fragmentation, reassembly, peer authentication,
retries and signed receipts. Keep journal data until the final receipt verifies.
Local transmit success gives no evidence of peer delivery.

## Board setup

Build `reddb_lora.cpp` with [RadioLib 7.4.0](https://github.com/jgromes/RadioLib/releases/tag/7.4.0)
and include `reddb_lora.h`. Use the board's SPI HAL and wire NSS, DIO1, reset
and BUSY in that order. Check the module's oscillator and RF switch wiring.
Choose an authorized frequency and power for the board, antenna and region.
Match frequency, bandwidth, spreading factor, coding rate, sync word and
preamble at both ends. Keep explicit headers and CRC enabled.

This C++ example uses the [SX1262 initialization API](https://github.com/jgromes/RadioLib/blob/7.4.0/src/modules/SX126x/SX1262.h).
Supply the board HAL, pins, radio settings, airtime policy and a synchronous
application loop. The loop may pass the opaque link pointer to C or Rust.
All objects must outlive their use. Keep calls on one task outside interrupts.

```cpp
#include <RadioLib.h>
#include "reddb_lora.h"

int run_peer(RadioLibHal &hal, uint32_t nss, uint32_t dio1, uint32_t reset, uint32_t busy,
             float frequency_mhz, int8_t power_dbm, float tcxo_v, bool use_ldo,
             reddb_lora_reserve reserve, void *policy, int (*run)(reddb_lora *)) {
    Module module(&hal, nss, dio1, reset, busy);
    SX1262 radio(&module);
    int status = radio.begin(frequency_mhz, 125.0f, 9, 7, RADIOLIB_SX126X_SYNC_WORD_PRIVATE,
                             power_dbm, 8, tcxo_v, use_ldo);
    if (status != RADIOLIB_ERR_NONE) {
        return status;
    }
    reddb_lora link{radio, 128, reserve, policy};
    return run(&link);
}
```

Set the same transport MTU on both peers, including the Rust fragmenter and
each link's `packet_limit`. Choose 20 through 255 bytes, including headers and
authentication overhead. The example uses 128 bytes. Individual packets may
be shorter. The adapter has one 255-byte transmit slot and uses a 255-byte
receive scratch buffer on the stack.

## Packet loop

- `reddb_lora_enqueue` copies one nonempty packet. On `REDDB_LORA_FULL`, keep
  the new fragment until the previous one has been sent or cancelled.
- `reddb_lora_flush` returns `REDDB_LORA_EMPTY` without work. Otherwise it
  asks `reserve(policy, airtime_us)` before every blocking transmit. Return
  exactly 1 only after charging the attempt to the regional budget. Any other
  result defers transmission with `REDDB_LORA_DEFERRED`. Keep the reservation
  even on a radio error. Success frees the slot. After a deferral or failure,
  retry the same slot with backoff while the transfer remains active.
- When abandoning a transfer, call `reddb_lora_cancel(link)` after any flush
  returns and before reusing the link. It returns `REDDB_LORA_OK` after
  dropping the packet or `REDDB_LORA_EMPTY` if the slot was already empty.
  Cancellation never calls the radio or refunds airtime. It cannot interrupt
  a blocking transmit or recall a packet that may have reached the peer.
- `reddb_lora_receive` listens once. Provide room for the configured limit.
  Only `REDDB_LORA_OK` copies bytes and returns a nonzero length. The radio
  is half duplex. Allow time for turnaround and a full response packet.

All four functions return zero on success. Positive codes distinguish local
conditions including `REDDB_LORA_SIZE` for bad lengths or insufficient space
and `REDDB_LORA_INVALID` for bad arguments, configuration or airtime.
Negative [RadioLib statuses](https://github.com/jgromes/RadioLib/blob/7.4.0/src/TypeDef.h)
propagate unchanged, including receive timeout and CRC mismatch.

## Timing and airtime

Use a monotonic deadline for the transfer, including retries and backoff.
In `reserve`, account for all users of the channel and permit a send only
when regional duty cycle, dwell time and channel access rules allow it.
Allow a margin for airtime estimation error. If the next permitted send
cannot fit before the deadline, cancel the packet.

`reddb_lora_flush` blocks and has no deadline argument. Bound the airtime
for the configured MTU and radio settings before calling it. Budget
`6 + (5 * max_airtime_us) / 1000` whole milliseconds plus a board-specific
bound for SPI, setup, policy checks, scheduling and cleanup. This covers
[RadioLib's transmit timeout](https://github.com/jgromes/RadioLib/blob/7.4.0/src/modules/SX126x/SX126x.cpp#L234-L253)
and the extra tick for its strict `>` check. The adapter rejects zero airtime
and estimates above `UINT32_MAX / 5`. In `reserve`, recheck the remaining
budget and the airtime cap before charging. Return 0 immediately if either
check fails. Skip the flush if its worst-case duration is unknown or exceeds
the remaining time.

For receive, skip the call if board overhead would exhaust the budget.
Otherwise subtract that overhead, round down to whole milliseconds and
cap at 65535 before converting to `uint16_t`.
Zero is invalid. A 1 ms budget returns `RADIOLIB_ERR_RX_TIMEOUT` without
starting the radio. For 2 through 65535 ms, the adapter reserves one tick
for [RadioLib's software timeout](https://github.com/jgromes/RadioLib/blob/7.4.0/src/modules/SX126x/SX126x.cpp#L279-L325)
and passes the rest in milliseconds. Passing zero to the driver would select
an automatic timeout. Neither call guarantees a wall-clock deadline if the
HAL or scheduler can stall.

## Rust binding

Include [link.rs](link.rs) as a module. Inside the board's `run` callback,
pass a non-null pointer to the initialized C++ link, the measured worst-case
send duration and a positive bound on receive overhead (both as Rust
`Duration`) to the unsafe `link` constructor. The caller
must keep the object, radio and policy alive and exclusively available
on that task until the Rust transport has been dropped. Include the
board overhead in the budget. The binding cancels a deferred or failed
packet before returning an error so the next batch starts with a free slot.

## Host check without RF

From this directory, set `RADIOLIB` to the extracted 7.4.0 source directory
and `BUILD` to a disposable path. Use a single-configuration CMake generator
and a GCC-compatible C++20 compiler.

```sh
cmake -S "$RADIOLIB" -B "$BUILD" -G Ninja
cmake --build "$BUILD" --target RadioLib
c++ -std=c++20 -isystem "$RADIOLIB/src" reddb_lora.cpp host/check.cpp \
    "$BUILD/libRadioLib.a" -o "$BUILD/lora-check"
"$BUILD/lora-check"
```

The host check overrides the SX1262 I/O methods and never initializes hardware.
It covers binary round trips, bounds, backpressure, denied and failed sends,
retry accounting, cancellation before link reuse, receive budgets and CRC
errors. Board timing, RF performance and regional compliance require separate
verification.
