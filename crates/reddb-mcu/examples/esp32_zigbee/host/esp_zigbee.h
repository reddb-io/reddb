#pragma once

#include <esp_zigbee_version.h>
#include <ezbee/aps.h>
#include <ezbee/bdb.h>
#include <ezbee/nwk.h>

_Static_assert(ESP_ZIGBEE_VER_MAJOR == 2 && ESP_ZIGBEE_VER_MINOR == 0 &&
                   ESP_ZIGBEE_VER_PATCH == 3,
               "Use esp-zigbee-lib 2.0.3");

#define portMAX_DELAY UINT32_MAX
bool esp_zigbee_lock_acquire(uint32_t ticks);
void esp_zigbee_lock_release(void);
