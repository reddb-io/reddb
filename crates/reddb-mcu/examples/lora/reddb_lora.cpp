#include "reddb_lora.h"

#include <RadioLib.h>
#include <string.h>

static_assert(RADIOLIB_VERSION == 0x07040000, "Use RadioLib 7.4.0");
static_assert(REDDB_LORA_MAX_PACKET == RADIOLIB_SX126X_MAX_PACKET_LENGTH,
              "Packet buffer must cover the SX1262 payload");

static bool valid(const reddb_lora *link) {
    return link && link->reserve && link->packet_limit > 0 &&
           link->packet_limit <= REDDB_LORA_MAX_PACKET && link->pending_size <= link->packet_limit;
}

int reddb_lora_enqueue(reddb_lora *link, const uint8_t *packet, size_t length) {
    if (!valid(link) || !packet) {
        return REDDB_LORA_INVALID;
    }
    if (length == 0 || length > link->packet_limit) {
        return REDDB_LORA_SIZE;
    }
    if (link->pending_size != 0) {
        return REDDB_LORA_FULL;
    }
    memcpy(link->pending, packet, length);
    link->pending_size = length;
    return REDDB_LORA_OK;
}

int reddb_lora_flush(reddb_lora *link) {
    if (!valid(link)) {
        return REDDB_LORA_INVALID;
    }
    if (link->pending_size == 0) {
        return REDDB_LORA_EMPTY;
    }
    const auto airtime_us = link->radio.getTimeOnAir(link->pending_size);
    if (airtime_us == 0 || airtime_us > UINT32_MAX / 5) {
        return REDDB_LORA_INVALID;
    }
    if (link->reserve(link->policy, static_cast<uint32_t>(airtime_us)) != 1) {
        return REDDB_LORA_DEFERRED;
    }
    const int status = link->radio.transmit(link->pending, link->pending_size);
    if (status == RADIOLIB_ERR_NONE) {
        link->pending_size = 0;
    }
    return status;
}

int reddb_lora_cancel(reddb_lora *link) {
    if (!valid(link)) {
        return REDDB_LORA_INVALID;
    }
    if (link->pending_size == 0) {
        return REDDB_LORA_EMPTY;
    }
    link->pending_size = 0;
    return REDDB_LORA_OK;
}

int reddb_lora_receive(reddb_lora *link, uint8_t *out, size_t capacity, size_t *length,
                       uint16_t timeout_ms) {
    if (!length) {
        return REDDB_LORA_INVALID;
    }
    *length = 0;
    if (!valid(link) || !out || timeout_ms == 0) {
        return REDDB_LORA_INVALID;
    }
    if (capacity < link->packet_limit) {
        return REDDB_LORA_SIZE;
    }
    constexpr uint16_t software_timeout_tick_ms = 1;
    if (timeout_ms <= software_timeout_tick_ms) {
        return RADIOLIB_ERR_RX_TIMEOUT;
    }
    uint8_t packet[REDDB_LORA_MAX_PACKET] = {};
    const auto radio_timeout_ms = timeout_ms - software_timeout_tick_ms;
    const int status = link->radio.receive(packet, sizeof packet, radio_timeout_ms);
    if (status != RADIOLIB_ERR_NONE) {
        return status;
    }
    const size_t received = link->radio.getPacketLength(false);
    if (received == 0 || received > link->packet_limit) {
        return REDDB_LORA_SIZE;
    }
    memcpy(out, packet, received);
    *length = received;
    return REDDB_LORA_OK;
}
