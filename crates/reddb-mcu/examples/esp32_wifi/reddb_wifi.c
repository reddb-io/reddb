#include "reddb_wifi.h"

#include <esp_mesh.h>
#include <esp_now.h>
#include <freertos/FreeRTOS.h>
#include <freertos/queue.h>
#include <freertos/task.h>
#include <stdatomic.h>
#include <string.h>

enum {
    MESH_LIMIT = 1200,
    NOW_LIMIT = ESP_NOW_MAX_DATA_LEN - 1,
    RX_DEPTH = 10,
    MAX_WAIT_MS = 60000,
    LINK_ERROR = -1,
    INVALID_FRAME = -2,
};

typedef struct {
    uint32_t session;
    uint8_t len;
    uint8_t bytes[NOW_LIMIT];
} frame_t;

static reddb_wifi_mode_t mode;
static mesh_addr_t local, peer;
static size_t mtu;
static _Atomic uint32_t generation;
static uint8_t mesh_buffer[MESH_MPS];
static StaticQueue_t rx_queue, tx_queue;
static uint8_t rx_storage[RX_DEPTH * sizeof(frame_t)], tx_storage[1];
static QueueHandle_t rx, confirmations;
static bool pending;

static bool unicast(const uint8_t *mac)
{
    return mac && !(mac[0] & 1) && memcmp(mac, (uint8_t[6]){0}, 6) != 0;
}

static bool matches(const uint8_t *src, const uint8_t *dst)
{
    return src && dst && memcmp(src, peer.addr, 6) == 0 && memcmp(dst, local.addr, 6) == 0;
}

static void received(const esp_now_recv_info_t *info, const uint8_t *bytes, int len)
{
    uint32_t session = atomic_load(&generation);
    if (!(session & 1) || !info || !matches(info->src_addr, info->des_addr) || !bytes ||
        len <= 0 || (size_t)len > mtu) {
        return;
    }
    frame_t frame = {.session = session, .len = (uint8_t)len};
    memcpy(frame.bytes, bytes, frame.len);
    (void)xQueueSend(rx, &frame, 0);
}

static void sent(const esp_now_send_info_t *info, esp_now_send_status_t status)
{
    if (info && info->ifidx == WIFI_IF_STA && matches(info->des_addr, info->src_addr)) {
        uint8_t ok = status == ESP_NOW_SEND_SUCCESS;
        (void)xQueueSend(confirmations, &ok, 0);
    }
}

bool reddb_wifi_init(reddb_wifi_mode_t kind, const uint8_t own[6], const uint8_t remote[6], size_t limit)
{
    if (mode || (kind != REDDB_WIFI_MESH && kind != REDDB_WIFI_NOW) ||
        !unicast(own) || !unicast(remote) || memcmp(own, remote, 6) == 0 ||
        limit < 20 || limit > (kind == REDDB_WIFI_MESH ? MESH_LIMIT : NOW_LIMIT)) {
        return false;
    }
    memcpy(local.addr, own, 6);
    memcpy(peer.addr, remote, 6);
    mtu = limit;
    if (kind == REDDB_WIFI_NOW) {
        rx = xQueueCreateStatic(RX_DEPTH, sizeof(frame_t), rx_storage, &rx_queue);
        confirmations = xQueueCreateStatic(1, sizeof(uint8_t), tx_storage, &tx_queue);
        if (!rx || !confirmations || esp_now_register_send_cb(sent) != ESP_OK) {
            return false;
        }
        if (esp_now_register_recv_cb(received) != ESP_OK) {
            esp_now_unregister_send_cb();
            return false;
        }
    }
    mode = kind;
    return true;
}

static esp_err_t mesh_read(mesh_addr_t *from, mesh_data_t *data, int ms, int *flags)
{
    *data = (mesh_data_t){.data = mesh_buffer, .size = sizeof(mesh_buffer)};
    return esp_mesh_recv(from, data, ms, flags, NULL, 0);
}

static bool drain_mesh(void)
{
    mesh_addr_t from;
    mesh_data_t data;
    int flags;
    for (int i = 0; i < 32; ++i) {
        esp_err_t rc = mesh_read(&from, &data, 0, &flags);
        if (rc != ESP_OK) {
            return rc == ESP_ERR_MESH_TIMEOUT;
        }
    }
    return false;
}

uint32_t reddb_wifi_open(void)
{
    uint32_t closed = atomic_load(&generation);
    if (!mode || (closed & 1)) {
        return 0;
    }
    if (mode == REDDB_WIFI_NOW) {
        esp_now_peer_info_t entry;
        if (esp_now_get_peer(peer.addr, &entry) != ESP_OK || entry.ifidx != WIFI_IF_STA ||
            !entry.encrypt || xQueueReset(rx) != pdPASS) {
            return 0;
        }
    } else if (!drain_mesh()) {
        return 0;
    }
    uint32_t session = closed + 1;
    return atomic_compare_exchange_strong(&generation, &closed, session) ? session : 0;
}

void reddb_wifi_close(uint32_t session)
{
    if (session & 1) {
        uint32_t closed = session + 1u;
        (void)atomic_compare_exchange_strong(&generation, &session, closed);
    }
}

void reddb_wifi_reset(void)
{
    uint32_t current = atomic_load(&generation);
    while (!atomic_compare_exchange_weak(&generation, &current, (current | 1u) + 1u)) {
    }
}

static bool active(uint32_t session)
{
    return (session & 1) && session == atomic_load(&generation);
}

static TickType_t ticks(uint32_t ms)
{
    if (ms > MAX_WAIT_MS) {
        ms = MAX_WAIT_MS;
    }
    return ms * configTICK_RATE_HZ / 1000;
}

static TickType_t remaining(TickType_t start, TickType_t budget)
{
    TickType_t elapsed = xTaskGetTickCount() - start;
    return elapsed < budget ? budget - elapsed : 0;
}

static int now_send(uint32_t session, const uint8_t *data, size_t len,
                    TickType_t start, TickType_t budget)
{
    uint8_t ok;
    if (xQueueReceive(confirmations, &ok, 0) != pdTRUE && pending) {
        return LINK_ERROR;
    }
    pending = false;
    if (!remaining(start, budget)) {
        return 0;
    }
    if (!active(session) || esp_now_send(peer.addr, data, len) != ESP_OK) {
        return LINK_ERROR;
    }
    pending = true;
    TickType_t wait = remaining(start, budget);
    if (!wait || xQueueReceive(confirmations, &ok, wait) != pdTRUE) {
        return 0;
    }
    pending = false;
    return ok ? (int)len : LINK_ERROR;
}

int reddb_wifi_send(uint32_t session, const uint8_t *data, size_t len, uint32_t timeout_ms)
{
    if (!active(session)) {
        return LINK_ERROR;
    }
    if (!data || !len || len > mtu) {
        return INVALID_FRAME;
    }
    TickType_t start = xTaskGetTickCount(), budget = ticks(timeout_ms);
    if (!budget) {
        return 0;
    }

    int result;
    if (mode == REDDB_WIFI_NOW) {
        result = now_send(session, data, len, start, budget);
    } else {
        memcpy(mesh_buffer, data, len);
        mesh_data_t packet = {.data = mesh_buffer, .size = (uint16_t)len,
                              .proto = MESH_PROTO_BIN, .tos = MESH_TOS_DEF};
        if (!remaining(start, budget)) {
            return 0;
        }
        if (!active(session)) {
            return LINK_ERROR;
        }
        esp_err_t rc = esp_mesh_send(&peer, &packet, MESH_DATA_P2P | MESH_DATA_NONBLOCK, NULL, 0);
        result = rc == ESP_OK ? (int)len : rc == ESP_ERR_MESH_TIMEOUT ? 0 : LINK_ERROR;
    }
    if (!active(session)) {
        return LINK_ERROR;
    }
    return remaining(start, budget) ? result : 0;
}

int reddb_wifi_receive(uint32_t session, uint8_t *out, size_t capacity, uint32_t timeout_ms)
{
    if (!out || !capacity) {
        return INVALID_FRAME;
    }
    TickType_t start = xTaskGetTickCount(), budget = ticks(timeout_ms);
    while (active(session)) {
        TickType_t wait = remaining(start, budget);
        if (!wait) {
            return 0;
        }
        frame_t frame;
        const uint8_t *bytes;
        size_t len;
        if (mode == REDDB_WIFI_NOW) {
            if (xQueueReceive(rx, &frame, wait) != pdTRUE) {
                return active(session) ? 0 : LINK_ERROR;
            }
            if (frame.session != session) {
                continue;
            }
            bytes = frame.bytes;
            len = frame.len;
        } else {
            mesh_addr_t from;
            mesh_data_t packet;
            int flags = 0;
            esp_err_t rc = mesh_read(&from, &packet, wait * 1000 / configTICK_RATE_HZ, &flags);
            if (rc != ESP_OK) {
                return rc == ESP_ERR_MESH_TIMEOUT && active(session) ? 0 : LINK_ERROR;
            }
            if (memcmp(from.addr, peer.addr, 6) != 0 || packet.proto != MESH_PROTO_BIN ||
                (flags & (MESH_DATA_FROMDS | MESH_DATA_GROUP))) {
                continue;
            }
            bytes = mesh_buffer;
            len = packet.size;
        }
        if (!active(session)) {
            return LINK_ERROR;
        }
        if (!remaining(start, budget)) {
            return 0;
        }
        if (!len || len > mtu || len > capacity) {
            return INVALID_FRAME;
        }
        memcpy(out, bytes, len);
        return (int)len;
    }
    return LINK_ERROR;
}
