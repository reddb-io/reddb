#pragma once

#include <stdint.h>
#include <string.h>

#define CONFIG_SOC_WIFI_ENABLED 1
#define CONFIG_SOC_WIFI_SUPPORTED 1
#define ESP_EVENT_DECLARE_BASE(name)
enum { ESP_IF_WIFI_STA, ESP_IF_WIFI_AP };
#include <esp_wifi_types_generic.h>

typedef int esp_err_t;
typedef uint32_t esp_ip4_addr_t;
typedef struct mesh_crypto_funcs mesh_crypto_funcs_t;
typedef struct wifi_pkt_rx_ctrl wifi_pkt_rx_ctrl_t;
enum { ESP_OK = 0, ESP_FAIL = -1, ESP_ERR_MESH_BASE = 0x4000 };

typedef uint32_t TickType_t;
typedef struct {
    size_t depth, item, count, head;
    uint8_t *storage;
} StaticQueue_t, *QueueHandle_t;

enum { pdPASS = 1, pdTRUE = 1 };

TickType_t xTaskGetTickCount(void);
QueueHandle_t xQueueCreateStatic(size_t depth, size_t item, uint8_t *storage, StaticQueue_t *queue);
int xQueueReset(QueueHandle_t queue);
int xQueueSend(QueueHandle_t queue, const void *item, TickType_t wait);
int xQueueReceive(QueueHandle_t queue, void *item, TickType_t wait);
