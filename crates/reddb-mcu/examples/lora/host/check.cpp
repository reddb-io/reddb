#include "../reddb_lora.h"

#include <RadioLib.h>
#include <cassert>
#include <cstring>

struct HostRadio final : SX1262 {
    HostRadio() : SX1262(nullptr) {}

    uint8_t packet[REDDB_LORA_MAX_PACKET] = {};
    size_t length = 0;
    int attempts = 0;
    int listens = 0;
    RadioLibTime_t last_timeout = 0;
    int16_t status = RADIOLIB_ERR_NONE;
    RadioLibTime_t airtime = 43210;

    RadioLibTime_t getTimeOnAir(size_t bytes) override {
        assert(bytes == 3 || bytes == REDDB_LORA_MAX_PACKET);
        return airtime;
    }

    int16_t transmit(const uint8_t *data, size_t bytes, uint8_t address) override {
        assert(address == 0 && bytes <= sizeof packet);
        ++attempts;
        std::memcpy(packet, data, bytes);
        length = bytes;
        return status;
    }

    int16_t receive(uint8_t *data, size_t capacity, RadioLibTime_t timeout) override {
        assert(capacity == sizeof packet && timeout != 0);
        last_timeout = timeout;
        ++listens;
        std::memcpy(data, packet, length);
        return status;
    }

    size_t getPacketLength(bool) override { return length; }
};

static int reserve_once(void *context, uint32_t airtime_us) {
    assert(airtime_us == 43210);
    int &permits = *static_cast<int *>(context);
    if (!permits) {
        return 0;
    }
    --permits;
    return 1;
}

static void check_abandonment(bool deferred) {
    HostRadio radio;
    int permits = deferred ? 0 : 2;
    reddb_lora link{radio, 128, reserve_once, &permits};
    const uint8_t abandoned[] = {1, 2, 3};
    const uint8_t next[] = {4, 5, 6};
    assert(reddb_lora_enqueue(&link, abandoned, sizeof abandoned) == REDDB_LORA_OK);
    radio.status = RADIOLIB_ERR_TX_TIMEOUT;
    assert(reddb_lora_flush(&link) == (deferred ? REDDB_LORA_DEFERRED : RADIOLIB_ERR_TX_TIMEOUT));
    if (deferred) {
        permits = 1;
    }
    assert(reddb_lora_cancel(&link) == REDDB_LORA_OK);
    assert(reddb_lora_cancel(&link) == REDDB_LORA_EMPTY);
    assert(reddb_lora_flush(&link) == REDDB_LORA_EMPTY);
    assert(permits == 1 && radio.attempts == (deferred ? 0 : 1));

    radio.status = RADIOLIB_ERR_NONE;
    assert(reddb_lora_enqueue(&link, next, sizeof next) == REDDB_LORA_OK);
    assert(reddb_lora_flush(&link) == REDDB_LORA_OK);
    assert(permits == 0 && radio.attempts == (deferred ? 1 : 2));
    assert(radio.length == sizeof next && std::memcmp(radio.packet, next, sizeof next) == 0);
}

int main() {
    check_abandonment(true);
    check_abandonment(false);

    HostRadio radio;
    int permits = 0;
    reddb_lora link{radio, 3, reserve_once, &permits};
    reddb_lora invalid{radio, 256, reserve_once, &permits};
    reddb_lora disabled{radio, 3, nullptr, nullptr};
    uint8_t data[] = {0, 255, 42, 7};
    assert(reddb_lora_enqueue(&invalid, data, 1) == REDDB_LORA_INVALID);
    assert(reddb_lora_enqueue(&disabled, data, 1) == REDDB_LORA_INVALID);
    assert(reddb_lora_cancel(nullptr) == REDDB_LORA_INVALID);
    assert(reddb_lora_cancel(&invalid) == REDDB_LORA_INVALID);
    assert(reddb_lora_enqueue(&link, data, 0) == REDDB_LORA_SIZE);
    assert(reddb_lora_enqueue(&link, data, 4) == REDDB_LORA_SIZE);
    assert(reddb_lora_flush(&link) == REDDB_LORA_EMPTY);
    assert(reddb_lora_enqueue(&link, data, 3) == REDDB_LORA_OK);
    data[1] = 1;
    assert(reddb_lora_enqueue(&link, data, 1) == REDDB_LORA_FULL);
    assert(reddb_lora_flush(&link) == REDDB_LORA_DEFERRED);
    assert(radio.attempts == 0);
    permits = 1;
    radio.airtime = 0;
    assert(reddb_lora_flush(&link) == REDDB_LORA_INVALID);
    radio.airtime = static_cast<RadioLibTime_t>(RADIOLIB_ERR_WRONG_MODEM);
    assert(reddb_lora_flush(&link) == REDDB_LORA_INVALID);
    assert(radio.attempts == 0 && permits == 1);
    radio.airtime = 43210;
    radio.status = RADIOLIB_ERR_TX_TIMEOUT;
    assert(reddb_lora_flush(&link) == RADIOLIB_ERR_TX_TIMEOUT);
    assert(reddb_lora_flush(&link) == REDDB_LORA_DEFERRED);
    assert(radio.attempts == 1);
    permits = 1;
    radio.status = RADIOLIB_ERR_NONE;
    assert(reddb_lora_flush(&link) == REDDB_LORA_OK);
    assert(reddb_lora_flush(&link) == REDDB_LORA_EMPTY);
    assert(radio.attempts == 2 && permits == 0);

    size_t count = 9;
    auto read = [&] { return reddb_lora_receive(&link, data, 3, &count, 50); };
    assert(reddb_lora_receive(&link, data, 2, &count, 50) == REDDB_LORA_SIZE);
    assert(reddb_lora_receive(&link, data, 3, &count, 0) == REDDB_LORA_INVALID);
    assert(reddb_lora_receive(&link, data, 3, &count, 1) == RADIOLIB_ERR_RX_TIMEOUT);
    assert(count == 0 && radio.listens == 0);
    assert(read() == REDDB_LORA_OK && count == 3);
    assert(radio.last_timeout == 49);
    assert(data[0] == 0 && data[1] == 255 && data[2] == 42 && data[3] == 7);
    data[0] = 99;
    radio.status = RADIOLIB_ERR_CRC_MISMATCH;
    assert(read() == RADIOLIB_ERR_CRC_MISMATCH && count == 0);
    radio.status = RADIOLIB_ERR_RX_TIMEOUT;
    assert(read() == RADIOLIB_ERR_RX_TIMEOUT && count == 0);
    assert(reddb_lora_receive(&link, data, 3, &count, 2) == RADIOLIB_ERR_RX_TIMEOUT);
    assert(radio.last_timeout == 1 && count == 0);
    assert(reddb_lora_receive(&link, data, 3, &count, UINT16_MAX) == RADIOLIB_ERR_RX_TIMEOUT);
    assert(radio.last_timeout == UINT16_MAX - 1 && count == 0);
    radio.status = RADIOLIB_ERR_NONE;
    radio.length = sizeof radio.packet;
    assert(read() == REDDB_LORA_SIZE && count == 0);
    radio.length = 0;
    assert(read() == REDDB_LORA_SIZE && count == 0 && data[0] == 99);

    reddb_lora full{radio, REDDB_LORA_MAX_PACKET, reserve_once, &permits};
    uint8_t maximum[REDDB_LORA_MAX_PACKET] = {};
    maximum[sizeof maximum - 1] = 17;
    permits = 1;
    assert(reddb_lora_enqueue(&full, maximum, sizeof maximum) == REDDB_LORA_OK);
    assert(reddb_lora_flush(&full) == REDDB_LORA_OK);
    maximum[sizeof maximum - 1] = 0;
    assert(reddb_lora_receive(&full, maximum, sizeof maximum, &count, 50) == REDDB_LORA_OK);
    assert(count == sizeof maximum && maximum[count - 1] == 17);
}
