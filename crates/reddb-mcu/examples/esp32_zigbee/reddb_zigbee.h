#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
    uint8_t peer_eui64[8];
    uint8_t local_endpoint;
    uint8_t peer_endpoint;
    uint16_t profile_id;
    uint16_t cluster_id;
    size_t max_payload;
} reddb_zigbee_config_t;

bool reddb_zigbee_init(const reddb_zigbee_config_t *config);
int reddb_zigbee_send(const uint8_t *bytes, size_t length, uint32_t timeout_ms);
int reddb_zigbee_receive(uint8_t *out, size_t capacity, uint32_t timeout_ms);

#ifdef __cplusplus
}
#endif
