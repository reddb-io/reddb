#include "reddb_zigbee.h"

#include <esp_zigbee.h>
#include <freertos/queue.h>
#include <freertos/task.h>
#include <string.h>

enum { MIN_MTU = 20, FRAME_BYTES = 127, RX_DEPTH = 4, FIRST_RESERVED_ADDRESS = 0xfff8 };

typedef struct {
    uint8_t length;
    uint8_t bytes[FRAME_BYTES];
} frame_t;

static reddb_zigbee_config_t config;
static ezb_extaddr_t peer;
static StaticQueue_t rx_queue, confirmation_queue;
static uint8_t rx_storage[RX_DEPTH * sizeof(frame_t)], confirmation_storage[1];
static QueueHandle_t rx, confirmations;
static ezb_apsde_data_req_t request;
static uint8_t tx[FRAME_BYTES];
static bool pending;

static bool indicate(const ezb_apsde_data_ind_t *ind)
{
    if (!ind || ind->dst_endpoint != config.local_endpoint ||
        ind->profile_id != config.profile_id || ind->cluster_id != config.cluster_id) {
        return false;
    }

    ezb_extaddr_t source;
    if (ind->status != 0 || !ind->asdu || !ind->asdu_length ||
        ind->asdu_length > config.max_payload || ind->src_endpoint != config.peer_endpoint ||
        ind->dst_address.addr_mode != EZB_ADDR_MODE_SHORT ||
        ind->src_address.addr_mode != EZB_ADDR_MODE_SHORT ||
        ind->dst_address.u.short_addr >= FIRST_RESERVED_ADDRESS ||
        ind->src_address.u.short_addr >= FIRST_RESERVED_ADDRESS ||
        !ezb_bdb_dev_joined() || ind->dst_address.u.short_addr != ezb_nwk_get_short_address() ||
        ezb_address_extended_by_short(ind->src_address.u.short_addr, &source) != EZB_ERR_NONE ||
        !ezb_eui64_compare(&peer, &source)) {
        return true;
    }

    frame_t frame = {.length = (uint8_t)ind->asdu_length};
    memcpy(frame.bytes, ind->asdu, frame.length);
    (void)xQueueSend(rx, &frame, 0);
    return true;
}

static void confirm(const ezb_apsde_data_confirm_t *result)
{
    if (!pending || !result || result->dst_address.addr_mode != EZB_ADDR_MODE_SHORT ||
        result->dst_address.u.short_addr != request.dst_address.u.short_addr ||
        result->src_endpoint != request.src_endpoint || result->dst_endpoint != request.dst_endpoint ||
        result->profile_id != request.profile_id || result->cluster_id != request.cluster_id) {
        return;
    }

    uint8_t ok = result->status == 0;
    if (ok && (!result->asdu || result->asdu_length != request.asdu_length ||
               memcmp(result->asdu, tx, request.asdu_length) != 0)) {
        return;
    }
    pending = false;
    (void)xQueueSend(confirmations, &ok, 0);
}

bool reddb_zigbee_init(const reddb_zigbee_config_t *settings)
{
    if (rx || !settings || settings->max_payload < MIN_MTU || settings->max_payload > FRAME_BYTES ||
        !settings->local_endpoint || settings->local_endpoint > 240 ||
        !settings->peer_endpoint || settings->peer_endpoint > 240 || !settings->profile_id) {
        return false;
    }
    memcpy(peer.u8, settings->peer_eui64, sizeof(peer.u8));
    if (ezb_eui64_is_invalid(&peer)) {
        return false;
    }

    config = *settings;
    confirmations = xQueueCreateStatic(1, sizeof(uint8_t), confirmation_storage, &confirmation_queue);
    if (!confirmations) {
        return false;
    }
    rx = xQueueCreateStatic(RX_DEPTH, sizeof(frame_t), rx_storage, &rx_queue);
    if (!rx) {
        return false;
    }
    ezb_apsde_data_indication_handler_register(indicate);
    ezb_apsde_data_confirm_handler_register(confirm);
    return true;
}

static bool submit(const uint8_t *bytes, size_t length)
{
    ezb_shortaddr_t destination;
    if (pending || !ezb_bdb_dev_joined() ||
        ezb_address_short_by_extended(&peer, &destination) != EZB_ERR_NONE ||
        destination >= FIRST_RESERVED_ADDRESS || destination == ezb_nwk_get_short_address()) {
        return false;
    }

    uint8_t stale;
    (void)xQueueReceive(confirmations, &stale, 0);
    memcpy(tx, bytes, length);
    request = (ezb_apsde_data_req_t){
        .dst_address = EZB_ADDRESS_SHORT(destination),
        .src_endpoint = config.local_endpoint,
        .dst_endpoint = config.peer_endpoint,
        .profile_id = config.profile_id,
        .cluster_id = config.cluster_id,
        .tx_options = EZB_APSDE_TX_OPT_ACK_TX,
        .radius = 0,
        .asdu_length = (uint16_t)length,
        .asdu = tx,
    };
    pending = true;
    if (ezb_apsde_data_request(&request) != EZB_ERR_NONE) {
        pending = false;
        return false;
    }
    return true;
}

static TickType_t wait_ticks(uint32_t timeout_ms)
{
    uint64_t ticks = (uint64_t)timeout_ms * configTICK_RATE_HZ / 1000;
    return ticks >= portMAX_DELAY ? portMAX_DELAY - 1 : (TickType_t)ticks;
}

int reddb_zigbee_send(const uint8_t *bytes, size_t length, uint32_t timeout_ms)
{
    if (!rx || !bytes || !length || length > config.max_payload) {
        return -1;
    }
    TickType_t remaining = wait_ticks(timeout_ms);
    if (!remaining) {
        return 0;
    }
    TimeOut_t timeout;
    vTaskSetTimeOutState(&timeout);
    if (!esp_zigbee_lock_acquire(remaining)) {
        return 0;
    }
    if (xTaskCheckForTimeOut(&timeout, &remaining) == pdTRUE) {
        esp_zigbee_lock_release();
        return 0;
    }
    bool submitted = submit(bytes, length);
    esp_zigbee_lock_release();
    if (!submitted) {
        return -1;
    }

    uint8_t ok;
    if (xTaskCheckForTimeOut(&timeout, &remaining) == pdTRUE ||
        xQueueReceive(confirmations, &ok, remaining) != pdTRUE) {
        return 0;
    }
    return ok ? (int)length : -1;
}

int reddb_zigbee_receive(uint8_t *out, size_t capacity, uint32_t timeout_ms)
{
    if (!rx || !out || !capacity) {
        return -1;
    }
    TickType_t remaining = wait_ticks(timeout_ms);
    frame_t frame;
    if (!remaining || xQueueReceive(rx, &frame, remaining) != pdTRUE) {
        return 0;
    }
    if (frame.length > capacity) {
        return -1;
    }
    memcpy(out, frame.bytes, frame.length);
    return frame.length;
}
