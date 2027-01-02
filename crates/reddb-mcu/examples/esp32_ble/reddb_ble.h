#ifndef REDDB_BLE_H
#define REDDB_BLE_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef bool (*reddb_ble_authorize_fn)(uint8_t type, const uint8_t identity[6], void *context);
typedef bool (*reddb_ble_receive_fn)(uint32_t session, const uint8_t *data, size_t len, void *context);

int reddb_ble_register(reddb_ble_authorize_fn authorize, reddb_ble_receive_fn receive, void *context);
void reddb_ble_reset(void);
uint16_t reddb_ble_payload_limit(uint32_t *session);
int reddb_ble_send(uint32_t session, const uint8_t *data, size_t len);

#ifdef __cplusplus
}
#endif

#endif
