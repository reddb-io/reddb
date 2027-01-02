#include "reddb_ble.h"

#include "host/ble_hs.h"

#if MYNEWT_VAL(BLE_EATT_CHAN_NUM) != 0
#error "RedDB BLE requires the fixed ATT bearer"
#endif
#if !MYNEWT_VAL(BLE_GATT_NOTIFY) || !MYNEWT_VAL(BLE_ATT_SVR_WRITE)
#error "RedDB BLE requires notifications and ATT Write Requests"
#endif

static const ble_uuid128_t service_uuid = BLE_UUID128_INIT(
    0x27, 0x81, 0x8a, 0x32, 0xfd, 0x7c, 0x87, 0xa4,
    0x89, 0x4e, 0x9b, 0x3c, 0x00, 0xb1, 0x81, 0x16);
static const ble_uuid128_t uplink_uuid = BLE_UUID128_INIT(
    0x27, 0x81, 0x8a, 0x32, 0xfd, 0x7c, 0x87, 0xa4,
    0x89, 0x4e, 0x9b, 0x3c, 0x01, 0xb1, 0x81, 0x16);
static const ble_uuid128_t downlink_uuid = BLE_UUID128_INIT(
    0x27, 0x81, 0x8a, 0x32, 0xfd, 0x7c, 0x87, 0xa4,
    0x89, 0x4e, 0x9b, 0x3c, 0x02, 0xb1, 0x81, 0x16);

static struct ble_gap_event_listener listener;
static reddb_ble_authorize_fn authorize_peer;
static reddb_ble_receive_fn receive_datagram;
static void *callback_context;
static uint16_t uplink_handle;
static uint16_t downlink_handle;
static uint16_t peer = BLE_HS_CONN_HANDLE_NONE;
static uint32_t session_id;

void reddb_ble_reset(void)
{
    peer = BLE_HS_CONN_HANDLE_NONE;
}

static bool authorized(uint16_t handle)
{
    struct ble_gap_conn_desc conn;
    return ble_gap_conn_find(handle, &conn) == 0 && conn.role == BLE_GAP_ROLE_SLAVE &&
           conn.sec_state.encrypted && conn.sec_state.authenticated && conn.sec_state.bonded &&
           authorize_peer(conn.peer_id_addr.type, conn.peer_id_addr.val, callback_context);
}

static int gap_event(struct ble_gap_event *event, void *arg)
{
    (void)arg;
    switch (event->type) {
    case BLE_GAP_EVENT_CONNECT:
        if (event->connect.status == 0 && event->connect.conn_handle == peer) {
            reddb_ble_reset();
        }
        break;
    case BLE_GAP_EVENT_SUBSCRIBE:
        if (event->subscribe.attr_handle != uplink_handle) {
            break;
        }
        if (!event->subscribe.cur_notify) {
            if (event->subscribe.conn_handle == peer) {
                reddb_ble_reset();
            }
        } else if (peer == BLE_HS_CONN_HANDLE_NONE && authorized(event->subscribe.conn_handle)) {
            peer = event->subscribe.conn_handle;
            if (++session_id == 0) {
                ++session_id;
            }
        }
        break;
    case BLE_GAP_EVENT_DISCONNECT:
        if (event->disconnect.conn.conn_handle == peer) {
            reddb_ble_reset();
        }
        break;
    case BLE_GAP_EVENT_ENC_CHANGE:
        if (event->enc_change.conn_handle == peer &&
            (event->enc_change.status != 0 || !authorized(peer))) {
            reddb_ble_reset();
        }
        break;
    }
    return 0;
}

uint16_t reddb_ble_payload_limit(uint32_t *session)
{
    if (session == NULL) {
        return 0;
    }
    *session = 0;
    if (peer == BLE_HS_CONN_HANDLE_NONE || !authorized(peer)) {
        reddb_ble_reset();
        return 0;
    }
    uint16_t mtu = ble_att_mtu(peer);
    if (mtu < BLE_ATT_MTU_DFLT) {
        reddb_ble_reset();
        return 0;
    }
    *session = session_id;
    return mtu - 3 > BLE_ATT_ATTR_MAX_LEN ? BLE_ATT_ATTR_MAX_LEN : mtu - 3;
}

int reddb_ble_send(uint32_t session, const uint8_t *data, size_t len)
{
    uint32_t current;
    uint16_t limit = reddb_ble_payload_limit(&current);
    if (limit == 0 || current != session) {
        return BLE_HS_ENOTCONN;
    }
    if (data == NULL || len == 0) {
        return BLE_HS_EINVAL;
    }
    if (len > limit) {
        return BLE_HS_EMSGSIZE;
    }
    struct os_mbuf *packet = ble_hs_mbuf_from_flat(data, (uint16_t)len);
    if (packet == NULL) {
        return BLE_HS_ENOMEM;
    }
    return ble_gatts_notify_custom(peer, uplink_handle, packet);
}

static int access_datagram(uint16_t handle, uint16_t attr, struct ble_gatt_access_ctxt *ctxt,
                           void *arg)
{
    (void)arg;
    if (ctxt->op != BLE_GATT_ACCESS_OP_WRITE_CHR || attr != downlink_handle) {
        return BLE_ATT_ERR_REQ_NOT_SUPPORTED;
    }
    if (ctxt->offset != 0) {
        return BLE_ATT_ERR_INVALID_OFFSET;
    }
    uint32_t session;
    if (handle != peer) {
        return BLE_ATT_ERR_INSUFFICIENT_AUTHOR;
    }
    uint16_t limit = reddb_ble_payload_limit(&session);
    if (limit == 0) {
        return BLE_ATT_ERR_INSUFFICIENT_AUTHOR;
    }
    uint16_t len = OS_MBUF_PKTLEN(ctxt->om);
    if (len == 0 || len > limit) {
        return BLE_ATT_ERR_INVALID_ATTR_VALUE_LEN;
    }
    uint8_t data[BLE_ATT_ATTR_MAX_LEN];
    if (os_mbuf_copydata(ctxt->om, 0, len, data) != 0) {
        return BLE_ATT_ERR_UNLIKELY;
    }
    return receive_datagram(session, data, len, callback_context) ? 0 : BLE_ATT_ERR_INSUFFICIENT_RES;
}

static const struct ble_gatt_chr_def characteristics[] = {
    {
        .uuid = &uplink_uuid.u,
        .access_cb = access_datagram,
        .flags = BLE_GATT_CHR_F_NOTIFY,
        .val_handle = &uplink_handle,
    },
    {
        .uuid = &downlink_uuid.u,
        .access_cb = access_datagram,
        .flags = BLE_GATT_CHR_F_WRITE | BLE_GATT_CHR_F_WRITE_ENC | BLE_GATT_CHR_F_WRITE_AUTHEN,
        .val_handle = &downlink_handle,
    },
    {0},
};

static const struct ble_gatt_svc_def services[] = {
    {
        .type = BLE_GATT_SVC_TYPE_PRIMARY,
        .uuid = &service_uuid.u,
        .characteristics = characteristics,
    },
    {0},
};

int reddb_ble_register(reddb_ble_authorize_fn authorize, reddb_ble_receive_fn receive, void *context)
{
    if (authorize == NULL || receive == NULL) {
        return BLE_HS_EINVAL;
    }
    if (authorize_peer != NULL) {
        return BLE_HS_EALREADY;
    }
    int rc = ble_gatts_count_cfg(services);
    if (rc == 0) {
        rc = ble_gatts_add_svcs(services);
    }
    if (rc == 0) {
        rc = ble_gap_event_listener_register(&listener, gap_event, NULL);
    }
    if (rc == 0) {
        authorize_peer = authorize;
        receive_datagram = receive;
        callback_context = context;
    }
    return rc;
}
