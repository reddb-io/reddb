#include "reddb_zigbee.h"

#include <assert.h>
#include <esp_zigbee.h>
#include <freertos/queue.h>
#include <stdio.h>

static const reddb_zigbee_config_t settings = {
    .peer_eui64 = {1, 2, 3, 4, 5, 6, 7, 8},
    .local_endpoint = 1,
    .peer_endpoint = 10,
    .profile_id = 0xc123,
    .cluster_id = 0xfc01,
    .max_payload = 4,
    .timeout_ticks = 50,
};
static const uint8_t binary[] = {0, 0xff, 0, 0x42};
static ezb_apsde_data_indication_callback_t indicate;
static ezb_apsde_data_confirm_callback_t confirm;
static const ezb_apsde_data_req_t *pending;
static bool locked, joined = true, mapped = true;
static ezb_shortaddr_t address = 0x1234;
static enum { SUCCESS, REJECT, FAILED, TIMEOUT } response;

void ezb_apsde_data_indication_handler_register(ezb_apsde_data_indication_callback_t cb)
{
    indicate = cb;
}

void ezb_apsde_data_confirm_handler_register(ezb_apsde_data_confirm_callback_t cb)
{
    confirm = cb;
}

bool esp_zigbee_lock_acquire(uint32_t ticks)
{
    assert(ticks == settings.timeout_ticks && !locked);
    locked = true;
    return true;
}

void esp_zigbee_lock_release(void)
{
    assert(locked);
    locked = false;
}

bool ezb_bdb_dev_joined(void) { return joined; }
ezb_shortaddr_t ezb_nwk_get_short_address(void) { return 0; }

ezb_err_t ezb_address_short_by_extended(const ezb_extaddr_t *peer, ezb_shortaddr_t *out)
{
    assert(locked && memcmp(peer->u8, settings.peer_eui64, 8) == 0);
    *out = address;
    return mapped ? EZB_ERR_NONE : EZB_ERR_NOT_FOUND;
}

ezb_err_t ezb_address_extended_by_short(ezb_shortaddr_t src, ezb_extaddr_t *out)
{
    memcpy(out->u8, settings.peer_eui64, 8);
    if (src != address) {
        out->u8[0]++;
    }
    return mapped ? EZB_ERR_NONE : EZB_ERR_NOT_FOUND;
}

ezb_err_t ezb_apsde_data_request(const ezb_apsde_data_req_t *req)
{
    assert(locked && !pending && req->tx_options == EZB_APSDE_TX_OPT_ACK_TX);
    assert(req->dst_address.addr_mode == EZB_ADDR_MODE_SHORT && req->dst_address.u.short_addr == address);
    assert(req->src_endpoint == settings.local_endpoint && req->dst_endpoint == settings.peer_endpoint);
    assert(req->profile_id == settings.profile_id && req->cluster_id == settings.cluster_id);
    assert(req->asdu_length == sizeof(binary) && memcmp(req->asdu, binary, sizeof(binary)) == 0);
    if (response == REJECT) {
        return EZB_ERR_NO_MEM;
    }
    pending = req;
    return EZB_ERR_NONE;
}

void host_wait(uint32_t ticks)
{
    assert(!locked && ticks == settings.timeout_ticks);
    if (!pending) {
        return;
    }
    ezb_apsde_data_confirm_t event = {
        .dst_address = pending->dst_address,
        .src_endpoint = pending->src_endpoint,
        .dst_endpoint = pending->dst_endpoint,
        .profile_id = pending->profile_id,
        .cluster_id = pending->cluster_id,
        .status = response == FAILED,
        .asdu = pending->asdu,
        .asdu_length = pending->asdu_length,
    };
    if (response == TIMEOUT) {
        event.asdu_length--;
        confirm(&event);
        event.asdu_length++;
        event.dst_address.u.short_addr++;
    } else {
        pending = NULL;
    }
    confirm(&event);
}

static void test_send(void)
{
    uint8_t input[sizeof(binary)];
    memcpy(input, binary, sizeof(input));
    assert(reddb_zigbee_send(NULL, 1) < 0);
    assert(reddb_zigbee_send(input, 0) < 0);
    assert(reddb_zigbee_send(input, SIZE_MAX) < 0);
    joined = false;
    assert(reddb_zigbee_send(input, sizeof(input)) < 0);
    joined = true;
    mapped = false;
    assert(reddb_zigbee_send(input, sizeof(input)) < 0);
    mapped = true;
    address = 0xfff8;
    assert(reddb_zigbee_send(input, sizeof(input)) < 0);
    address = 0x2345;
    response = REJECT;
    assert(reddb_zigbee_send(input, sizeof(input)) < 0);
    response = TIMEOUT;
    assert(reddb_zigbee_send(input, sizeof(input)) == 0);
    memset(input, 9, sizeof(input));
    assert(reddb_zigbee_send(input, sizeof(input)) < 0);
    assert(pending && memcmp(pending->asdu, binary, sizeof(binary)) == 0);
    response = SUCCESS;
    host_wait(settings.timeout_ticks);
    response = FAILED;
    assert(reddb_zigbee_send(binary, sizeof(binary)) < 0);
    response = SUCCESS;
    assert(reddb_zigbee_send(binary, sizeof(binary)) == (int)sizeof(binary));
}

static void test_receive(void)
{
    uint8_t input[sizeof(binary)], out[sizeof(binary)];
    memcpy(input, binary, sizeof(input));
    ezb_apsde_data_ind_t event = {
        .dst_address = EZB_ADDRESS_SHORT(0),
        .src_address = EZB_ADDRESS_SHORT(address),
        .dst_endpoint = settings.local_endpoint,
        .src_endpoint = settings.peer_endpoint,
        .profile_id = settings.profile_id,
        .cluster_id = settings.cluster_id,
        .asdu = input,
        .asdu_length = sizeof(input),
    };

    assert(!indicate(NULL));
    assert(!indicate(&(ezb_apsde_data_ind_t){0}));
    ezb_apsde_data_ind_t bad = event;
    bad.dst_endpoint++;
    assert(!indicate(&bad));
    bad = event;
    bad.profile_id++;
    assert(!indicate(&bad));
    bad = event;
    bad.cluster_id++;
    assert(!indicate(&bad));
    bad = event;
    bad.src_address.u.short_addr++;
    assert(indicate(&bad));
    bad = event;
    bad.dst_address.u.short_addr = 0xffff;
    assert(indicate(&bad));
    bad.dst_address = EZB_ADDRESS_SHORT(1);
    assert(indicate(&bad));
    bad = event;
    bad.dst_address.addr_mode = EZB_ADDR_MODE_GROUP;
    assert(indicate(&bad));
    bad = event;
    bad.src_address.addr_mode = EZB_ADDR_MODE_EXT;
    assert(indicate(&bad));
    bad = event;
    bad.src_endpoint++;
    assert(indicate(&bad));
    bad = event;
    bad.asdu_length++;
    assert(indicate(&bad));
    bad.asdu_length = 0;
    assert(indicate(&bad));
    bad = event;
    bad.status = 1;
    assert(indicate(&bad));
    bad = event;
    bad.asdu = NULL;
    assert(indicate(&bad));
    mapped = false;
    assert(indicate(&event));
    mapped = true;
    assert(reddb_zigbee_receive(out, sizeof(out)) == 0);

    assert(indicate(&event));
    memset(input, 9, sizeof(input));
    assert(reddb_zigbee_receive(out, sizeof(out)) == (int)sizeof(binary));
    assert(memcmp(out, binary, sizeof(binary)) == 0);
    assert(indicate(&event));
    assert(reddb_zigbee_receive(out, sizeof(out) - 1) < 0);
    assert(memcmp(out, binary, sizeof(binary)) == 0);
    for (int i = 0; i < 5; i++) {
        input[0] = (uint8_t)i;
        assert(indicate(&event));
    }
    for (int i = 0; i < 4; i++) {
        assert(reddb_zigbee_receive(out, sizeof(out)) == (int)sizeof(input) && out[0] == i);
    }
    assert(reddb_zigbee_receive(out, sizeof(out)) == 0);
}

int main(void)
{
    assert(reddb_zigbee_send(binary, sizeof(binary)) < 0);
    reddb_zigbee_config_t config = settings;
    config.max_payload = 128;
    assert(!reddb_zigbee_init(&config));
    config = settings;
    config.peer_endpoint = 255;
    assert(!reddb_zigbee_init(&config));
    config = settings;
    memset(config.peer_eui64, 0, 8);
    assert(!reddb_zigbee_init(&config));
    assert(reddb_zigbee_init(&settings));
    assert(!reddb_zigbee_init(&settings));
    test_send();
    test_receive();
    puts("Zigbee APS adapter tests passed");
}
