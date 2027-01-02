#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef enum {
    REDDB_WIFI_MESH = 1,
    REDDB_WIFI_NOW = 2,
} reddb_wifi_mode_t;

bool reddb_wifi_init(reddb_wifi_mode_t mode, const uint8_t local[6], const uint8_t peer[6], size_t mtu);
uint32_t reddb_wifi_open(void);
void reddb_wifi_close(uint32_t session);
void reddb_wifi_reset(void);
int reddb_wifi_send(uint32_t session, const uint8_t *data, size_t len, uint32_t timeout_ms);
int reddb_wifi_receive(uint32_t session, uint8_t *out, size_t capacity, uint32_t timeout_ms);

#ifdef __cplusplus
}
#endif
