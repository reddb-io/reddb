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

Set the same packet limit on the Rust fragmenter and both radios. The example
uses 128 bytes including all application headers and authentication overhead.
Valid limits are 1 through 255 bytes. The adapter has one 255-byte transmit
slot and uses a 255-byte receive scratch buffer on the stack.

## Packet loop

- `reddb_lora_enqueue` copies one nonempty packet. On `REDDB_LORA_FULL`, keep
  the new fragment and retry after draining the previous one.
- `reddb_lora_flush` returns `REDDB_LORA_EMPTY` without work. Otherwise it
  asks `reserve(policy, airtime_us)` before every blocking transmit. Return
  exactly 1 only after charging the attempt to the regional budget. Any other
  result defers transmission with `REDDB_LORA_DEFERRED`. Keep the reservation
  even on a radio error. Only success frees the slot. Schedule the next attempt
  with backoff, allowing time to listen for responses.
- The policy must use a monotonic clock, account for all users of the channel
  and enforce applicable limits including duty cycle, dwell time and any
  channel access requirements. Allow a margin for estimation and hardware
  timing. The adapter uses [RadioLib's airtime estimate](https://github.com/jgromes/RadioLib/blob/7.4.0/src/modules/SX126x/SX126x.h)
  in microseconds. It rejects zero and values that overflow the driver's
  fivefold timeout calculation on a 32-bit board. There is no default permit.
- `reddb_lora_receive` listens once for 1–65535 ms. Provide room for the
  configured limit. Only `REDDB_LORA_OK` copies bytes and returns a nonzero
  length. The radio is half duplex and can miss packets outside receive
  windows. Coordinate turnarounds and allow a full packet to arrive.

All three functions return zero on success. Positive codes distinguish local
conditions including `REDDB_LORA_SIZE` for bad lengths or insufficient space
and `REDDB_LORA_INVALID` for bad arguments, configuration or airtime.
Negative [RadioLib statuses](https://github.com/jgromes/RadioLib/blob/7.4.0/src/TypeDef.h)
propagate unchanged, including receive timeout and CRC mismatch.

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
retry accounting, timeouts and CRC errors. Board timing, RF performance and
regional compliance require separate verification.
