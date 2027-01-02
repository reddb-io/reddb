#include "reddb_ble.h"

#include <assert.h>
#include <string.h>
#include "host/ble_hs.h"

enum { GATEWAY = 0, SECOND = 1, UPLINK = 7, DOWNLINK = 10 };
static struct ble_gap_conn_desc conn = {
    .role = BLE_GAP_ROLE_SLAVE,
    .sec_state = {.encrypted = 1, .authenticated = 1, .bonded = 1},
    .peer_id_addr = {.type = BLE_ADDR_RANDOM, .val = {1, 2, 3, 4, 5, 0xc0}},
};
static struct ble_gap_event_listener *events;
static const struct ble_gatt_chr_def *chars;
static uint16_t mtu = 23;
static uint8_t bytes[513] = {0, 0xff, 0x42, [19] = 0x80, [511] = 0xfe};
static uint32_t active;
static bool full;
static bool exhausted;
static int notify_status;
static int notifications;
static int deliveries;
static struct os_mbuf tx;

int ble_gatts_count_cfg(const struct ble_gatt_svc_def *defs)
{
    assert(defs[0].type == BLE_GATT_SVC_TYPE_PRIMARY && defs[1].type == 0);
    chars = defs[0].characteristics;
    assert(chars[0].flags == BLE_GATT_CHR_F_NOTIFY);
    assert(chars[1].flags == (BLE_GATT_CHR_F_WRITE | BLE_GATT_CHR_F_WRITE_ENC |
                              BLE_GATT_CHR_F_WRITE_AUTHEN));
    assert(chars[2].uuid == NULL);
    return 0;
}

int ble_gatts_add_svcs(const struct ble_gatt_svc_def *defs)
{
    assert(defs[0].characteristics == chars);
    *chars[0].val_handle = UPLINK;
    *chars[1].val_handle = DOWNLINK;
    return 0;
}

int ble_gap_event_listener_register(struct ble_gap_event_listener *listener,
                                    ble_gap_event_fn *fn, void *arg)
{
    events = listener;
    events->fn = fn;
    events->arg = arg;
    return 0;
}

int ble_gap_conn_find(uint16_t handle, struct ble_gap_conn_desc *desc)
{
    *desc = conn;
    desc->conn_handle = handle;
    return 0;
}

uint16_t ble_att_mtu(uint16_t handle)
{
    assert(handle == GATEWAY);
    return mtu;
}

struct os_mbuf *ble_hs_mbuf_from_flat(const void *data, uint16_t len)
{
    assert(len && len <= sizeof(bytes) && memcmp(data, bytes, len) == 0);
    tx.om_len = len;
    return exhausted ? NULL : &tx;
}

int ble_gatts_notify_custom(uint16_t handle, uint16_t attr, struct os_mbuf *packet)
{
    assert(handle == GATEWAY && attr == UPLINK && packet == &tx);
    ++notifications;
    return notify_status;
}

int os_mbuf_copydata(const struct os_mbuf *m, int off, int len, void *dst)
{
    assert(off == 0 && len <= BLE_ATT_ATTR_MAX_LEN);
    for (; m != NULL && len > 0; m = SLIST_NEXT(m, om_next)) {
        assert(m->om_len <= len);
        memcpy(dst, m->om_data, m->om_len);
        dst = (uint8_t *)dst + m->om_len;
        len -= m->om_len;
    }
    return len == 0 ? 0 : -1;
}

static bool authorize(uint8_t type, const uint8_t identity[6], void *context)
{
    return type == BLE_ADDR_RANDOM && memcmp(identity, context, 6) == 0;
}

static bool receive(uint32_t session, const uint8_t *data, size_t len, void *context)
{
    assert(context && session == active && len > 0 && len <= 512);
    assert(memcmp(data, bytes, len) == 0);
    if (full) {
        return false;
    }
    ++deliveries;
    return true;
}

static void subscribe(uint16_t handle, uint16_t attr, bool enabled)
{
    struct ble_gap_event event = {.type = BLE_GAP_EVENT_SUBSCRIBE};
    event.subscribe.attr_handle = attr;
    event.subscribe.conn_handle = handle;
    event.subscribe.cur_notify = enabled;
    assert(events->fn(&event, events->arg) == 0);
}

static int write_packet(uint16_t handle, uint16_t len)
{
    struct {
        struct os_mbuf head;
        struct os_mbuf_pkthdr header;
    } packet = {0};
    struct os_mbuf tail = {0};
    packet.header.omp_len = len;
    packet.head.om_pkthdr_len = sizeof(packet.header);
    packet.head.om_data = bytes;
    packet.head.om_len = len / 2;
    tail.om_data = bytes + packet.head.om_len;
    tail.om_len = len - packet.head.om_len;
    SLIST_NEXT(&packet.head, om_next) = &tail;
    struct ble_gatt_access_ctxt ctxt = {.op = BLE_GATT_ACCESS_OP_WRITE_CHR, .om = &packet.head};
    return chars[1].access_cb(handle, DOWNLINK, &ctxt, chars[1].arg);
}

int main(void)
{
    uint8_t allowed[] = {1, 2, 3, 4, 5, 0xc0};
    assert(reddb_ble_register(NULL, receive, allowed) == BLE_HS_EINVAL);
    assert(reddb_ble_register(authorize, receive, allowed) == 0);
    assert(events && events->fn && chars && chars[1].access_cb);
    assert(reddb_ble_register(authorize, receive, allowed) == BLE_HS_EALREADY);
    subscribe(GATEWAY, DOWNLINK, true);
    assert(write_packet(GATEWAY, 1) == BLE_ATT_ERR_INSUFFICIENT_AUTHOR);
    conn.sec_state.encrypted = 0;
    subscribe(GATEWAY, UPLINK, true);
    conn.sec_state.encrypted = 1;
    assert(reddb_ble_payload_limit(&active) == 0 && active == 0);
    conn.sec_state.authenticated = 0;
    subscribe(GATEWAY, UPLINK, true);
    conn.sec_state.authenticated = 1;
    assert(reddb_ble_payload_limit(&active) == 0);
    conn.sec_state.bonded = 0;
    subscribe(GATEWAY, UPLINK, true);
    conn.sec_state.bonded = 1;
    assert(reddb_ble_payload_limit(&active) == 0);
    allowed[0] = 0;
    subscribe(GATEWAY, UPLINK, true);
    assert(reddb_ble_send(0, bytes, 1) == BLE_HS_ENOTCONN);
    allowed[0] = 1;
    subscribe(GATEWAY, UPLINK, true);
    assert(reddb_ble_payload_limit(&active) == 20 && active != 0);
    subscribe(SECOND, UPLINK, true);
    assert(write_packet(SECOND, 20) == BLE_ATT_ERR_INSUFFICIENT_AUTHOR);
    subscribe(SECOND, UPLINK, false);
    assert(write_packet(GATEWAY, 0) == BLE_ATT_ERR_INVALID_ATTR_VALUE_LEN);
    assert(write_packet(GATEWAY, 21) == BLE_ATT_ERR_INVALID_ATTR_VALUE_LEN);
    full = true;
    assert(write_packet(GATEWAY, 20) == BLE_ATT_ERR_INSUFFICIENT_RES);
    full = false;
    assert(write_packet(GATEWAY, 20) == 0 && deliveries == 1);
    assert(reddb_ble_send(active, bytes, 0) == BLE_HS_EINVAL);
    assert(reddb_ble_send(active, bytes, 21) == BLE_HS_EMSGSIZE);
    assert(reddb_ble_send(active, bytes, SIZE_MAX) == BLE_HS_EMSGSIZE);
    exhausted = true;
    assert(reddb_ble_send(active, bytes, 20) == BLE_HS_ENOMEM && notifications == 0);
    exhausted = false;
    notify_status = BLE_HS_EBUSY;
    assert(reddb_ble_send(active, bytes, 20) == BLE_HS_EBUSY && notifications == 1);
    notify_status = 0;
    assert(reddb_ble_send(active, bytes, 20) == 0 && tx.om_len == 20 && notifications == 2);
    mtu = 247;
    assert(reddb_ble_payload_limit(&active) == 244);
    assert(write_packet(GATEWAY, 244) == 0 && deliveries == 2);
    mtu = 517;
    assert(reddb_ble_payload_limit(&active) == 512);
    assert(write_packet(GATEWAY, 512) == 0 && deliveries == 3);
    assert(write_packet(GATEWAY, 513) == BLE_ATT_ERR_INVALID_ATTR_VALUE_LEN);
    assert(reddb_ble_send(active, bytes, 512) == 0 && tx.om_len == 512);
    assert(reddb_ble_send(active, bytes, 513) == BLE_HS_EMSGSIZE);
    uint32_t stale = active;
    struct ble_gap_event event = {.type = BLE_GAP_EVENT_DISCONNECT};
    event.disconnect.conn.conn_handle = GATEWAY;
    events->fn(&event, events->arg);
    subscribe(GATEWAY, UPLINK, true);
    assert(reddb_ble_send(stale, bytes, 1) == BLE_HS_ENOTCONN);
    assert(reddb_ble_payload_limit(&active) == 512 && active != stale);
    subscribe(GATEWAY, UPLINK, false);
    assert(reddb_ble_send(active, bytes, 1) == BLE_HS_ENOTCONN);
    subscribe(GATEWAY, UPLINK, true);
    assert(reddb_ble_payload_limit(&active) == 512);
    conn.sec_state.encrypted = 0;
    assert(write_packet(GATEWAY, 20) == BLE_ATT_ERR_INSUFFICIENT_AUTHOR);
    conn.sec_state.encrypted = 1;
    subscribe(GATEWAY, UPLINK, true);
    assert(reddb_ble_payload_limit(&active) == 512);
    allowed[0] = 0;
    assert(reddb_ble_send(active, bytes, 20) == BLE_HS_ENOTCONN);
    allowed[0] = 1;
    subscribe(GATEWAY, UPLINK, true);
    assert(reddb_ble_payload_limit(&active) == 512);
    event.type = BLE_GAP_EVENT_ENC_CHANGE;
    event.enc_change.conn_handle = GATEWAY;
    event.enc_change.status = BLE_HS_EENCRYPT;
    events->fn(&event, events->arg);
    assert(reddb_ble_send(active, bytes, 20) == BLE_HS_ENOTCONN);
    subscribe(GATEWAY, UPLINK, true);
    mtu = 0;
    assert(reddb_ble_payload_limit(&active) == 0);
    mtu = 23;
    subscribe(GATEWAY, UPLINK, true);
    assert(reddb_ble_payload_limit(&active) == 20);
    reddb_ble_reset();
    assert(reddb_ble_send(active, bytes, 20) == BLE_HS_ENOTCONN);
    assert(notifications == 3 && deliveries == 3);
    return 0;
}
