#include "reddb_wifi.h"

#include <assert.h>
#include <esp_mesh.h>
#include <esp_now.h>
#include <stdio.h>

static uint8_t own[6] = {2, 1}, peer[6] = {2, 2}, other[6] = {2, 3};
static uint8_t input[MESH_MPS] = {0xd1, 0, 0xff}, out[MESH_MPS];
static TickType_t now, last_wait, send_cost, tick_cost;
static int sends, mtu;
static bool reset_on_read, reset_on_tick, reject;
static esp_now_recv_cb_t receive_cb;
static esp_now_send_cb_t send_cb;
static bool encrypted, delay_ack, fail_ack;
static int queued, mesh_size, flags, foreign;

enum { MS = 100, TICKS = configTICK_RATE_HZ / 10 };

TickType_t xTaskGetTickCount(void)
{
    TickType_t tick = now;
    now += tick_cost;
    if (reset_on_tick) {
        reset_on_tick = false;
        reddb_wifi_reset();
    }
    return tick;
}

QueueHandle_t xQueueCreateStatic(size_t depth, size_t item, uint8_t *storage, StaticQueue_t *queue)
{
    *queue = (StaticQueue_t){.depth = depth, .item = item, .storage = storage};
    return queue;
}

int xQueueReset(QueueHandle_t q)
{
    q->head = q->count = 0;
    return pdPASS;
}

int xQueueSend(QueueHandle_t q, const void *item, TickType_t wait)
{
    assert(!wait);
    if (q->count == q->depth) {
        return 0;
    }
    memcpy(q->storage + (q->head + q->count) % q->depth * q->item, item, q->item);
    q->count++;
    return pdTRUE;
}

int xQueueReceive(QueueHandle_t q, void *item, TickType_t wait)
{
    last_wait = wait;
    if (!q->count) {
        now += wait;
        return 0;
    }
    if (reset_on_read) {
        reddb_wifi_reset();
    }
    memcpy(item, q->storage + q->head * q->item, q->item);
    q->head = (q->head + 1) % q->depth;
    q->count--;
    return pdTRUE;
}

esp_err_t esp_now_register_send_cb(esp_now_send_cb_t cb)
{
    send_cb = cb;
    return ESP_OK;
}

esp_err_t esp_now_unregister_send_cb(void)
{
    send_cb = NULL;
    return ESP_OK;
}

esp_err_t esp_now_register_recv_cb(esp_now_recv_cb_t cb)
{
    if (reject) {
        return ESP_FAIL;
    }
    receive_cb = cb;
    return ESP_OK;
}

esp_err_t esp_now_get_peer(const uint8_t *mac, esp_now_peer_info_t *entry)
{
    assert(memcmp(mac, peer, 6) == 0);
    *entry = (esp_now_peer_info_t){.ifidx = WIFI_IF_STA, .encrypt = encrypted};
    return ESP_OK;
}

static void confirm(uint8_t *dst, bool ok)
{
    esp_now_send_info_t info = {.src_addr = own, .des_addr = dst, .ifidx = WIFI_IF_STA};
    send_cb(&info, ok ? ESP_NOW_SEND_SUCCESS : ESP_NOW_SEND_FAIL);
}

esp_err_t esp_now_send(const uint8_t *mac, const uint8_t *bytes, size_t len)
{
    assert(memcmp(peer, mac, 6) == 0 && len == (size_t)mtu && !memcmp(bytes, input, len));
    sends++;
    now += send_cost;
    if (reject) {
        return ESP_FAIL;
    }
    confirm(other, true);
    if (!delay_ack) {
        confirm(peer, !fail_ack);
    }
    return ESP_OK;
}

esp_err_t esp_mesh_send(const mesh_addr_t *to, const mesh_data_t *packet, int flag,
                        const mesh_opt_t opt[], int count)
{
    assert(!memcmp(to->addr, peer, 6) && flag == (MESH_DATA_P2P | MESH_DATA_NONBLOCK));
    assert(!opt && !count && packet->proto == MESH_PROTO_BIN && packet->tos == MESH_TOS_DEF);
    assert(packet->size == mtu && !memcmp(packet->data, input, mtu));
    sends++;
    now += send_cost;
    return reject ? ESP_FAIL : ESP_OK;
}

esp_err_t esp_mesh_recv(mesh_addr_t *from, mesh_data_t *packet, int ms, int *flag,
                        mesh_opt_t opt[], int count)
{
    assert(!opt && !count && ms >= 0 && ms <= 60000 && packet->size == MESH_MPS);
    last_wait = ms * configTICK_RATE_HZ / 1000;
    if (reset_on_read) {
        reddb_wifi_reset();
    }
    if (!queued) {
        now += last_wait;
        return ESP_ERR_MESH_TIMEOUT;
    }
    queued--;
    now += ms != 0;
    memcpy(from->addr, foreign ? other : peer, 6);
    if (foreign) {
        foreign--;
    }
    packet->proto = MESH_PROTO_BIN;
    *flag = flags;
    memcpy(packet->data, input, mesh_size);
    packet->size = (uint16_t)mesh_size;
    return ESP_OK;
}

static void deliver(uint8_t *src, uint8_t *dst, int len)
{
    esp_now_recv_info_t info = {.src_addr = src, .des_addr = dst};
    receive_cb(&info, input, len);
}

static void enqueue(void)
{
    if (receive_cb) {
        deliver(peer, own, mtu);
    } else {
        queued++;
        mesh_size = mtu;
    }
}

static void test_mesh(uint32_t session)
{
    queued = 2;
    foreign = 1;
    mesh_size = mtu;
    flags = MESH_DATA_TODS;
    now = UINT32_MAX;
    assert(reddb_wifi_receive(session, out, mtu, MS) == mtu);
    assert(last_wait == TICKS - 1 && !memcmp(out, input, mtu));
    flags = MESH_DATA_GROUP;
    enqueue();
    assert(!reddb_wifi_receive(session, out, mtu, MS));
    flags = MESH_DATA_FROMDS;
    enqueue();
    assert(!reddb_wifi_receive(session, out, mtu, MS));
    flags = 0;
    enqueue();
    mesh_size = MESH_MPS;
    out[0] = 0;
    assert(reddb_wifi_receive(session, out, sizeof(out), MS) == -2 && !out[0]);
    queued = foreign = TICKS + 1;
    assert(!reddb_wifi_receive(session, out, mtu, MS) && queued == 1);
    queued = foreign = 0;
}

static uint32_t test_now(uint32_t session)
{
    deliver(other, own, mtu);
    deliver(peer, other, mtu);
    deliver(peer, own, 0);
    deliver(peer, own, -1);
    deliver(peer, own, ESP_NOW_MAX_DATA_LEN);
    assert(!reddb_wifi_receive(session, out, sizeof(out), MS));
    for (int i = 0; i < 11; i++) {
        input[1] = (uint8_t)i;
        enqueue();
    }
    input[1] = 0;
    for (int i = 0; i < 10; i++) {
        assert(reddb_wifi_receive(session, out, mtu, MS) == mtu && out[1] == i);
    }
    assert(!reddb_wifi_receive(session, out, mtu, MS));

    now = UINT32_MAX;
    send_cost = 2;
    fail_ack = true;
    assert(reddb_wifi_send(session, input, mtu, MS) < 0 && last_wait == TICKS - 2);
    delay_ack = true;
    assert(!reddb_wifi_send(session, input, mtu, MS));
    int submitted = sends;
    reddb_wifi_reset();
    session = reddb_wifi_open();
    assert(session && reddb_wifi_send(session, input, mtu, MS) < 0 && sends == submitted);
    confirm(peer, true);
    delay_ack = false;
    assert(reddb_wifi_send(session, input, mtu, MS) < 0 && sends == submitted + 1);
    fail_ack = false;
    assert(reddb_wifi_send(session, input, mtu, MS) == mtu);

    delay_ack = true;
    assert(!reddb_wifi_send(session, input, mtu, MS));
    delay_ack = false;
    submitted = sends;
    confirm(peer, true);
    reset_on_read = true;
    assert(reddb_wifi_send(session, input, mtu, MS) < 0);
    assert(sends == submitted);
    reset_on_read = false;
    uint32_t next = reddb_wifi_open();
    assert(next && next != session);
    assert(reddb_wifi_send(next, input, mtu, MS) == mtu);
    return next;
}

int main(int argc, char **argv)
{
    assert(argc == 2);
    bool mesh = strcmp(argv[1], "mesh") == 0;
    reddb_wifi_mode_t kind = mesh ? REDDB_WIFI_MESH : REDDB_WIFI_NOW;
    mtu = mesh ? 1200 : 249;
    assert(!reddb_wifi_open());
    assert(!reddb_wifi_init(kind, own, own, mtu));
    assert(!reddb_wifi_init(kind, own, (uint8_t[6]){0}, mtu));
    assert(!reddb_wifi_init(kind, own, (uint8_t[6]){1}, mtu));
    assert(!reddb_wifi_init(kind, own, peer, 19));
    assert(!reddb_wifi_init(kind, own, peer, mtu + 1));
    if (!mesh) {
        reject = true;
        assert(!reddb_wifi_init(kind, own, peer, mtu) && !send_cb);
        reject = false;
    }
    assert(reddb_wifi_init(kind, own, peer, mtu));
    assert(!reddb_wifi_init(kind, own, other, mtu));
    if (mesh) {
        queued = 33;
        assert(!reddb_wifi_open() && queued == 1);
        reset_on_read = true;
        assert(!reddb_wifi_open() && !queued);
        reset_on_read = false;
    } else {
        assert(!reddb_wifi_open());
        encrypted = true;
    }
    uint32_t session = reddb_wifi_open();
    assert(session && !reddb_wifi_open());
    assert(reddb_wifi_send(session, NULL, mtu, MS) < 0);
    assert(reddb_wifi_send(session, input, 0, MS) < 0);
    assert(reddb_wifi_send(session, input, SIZE_MAX, MS) < 0);
    assert(!reddb_wifi_send(session, input, mtu, 0) && !sends);
    if (configTICK_RATE_HZ < 1000) {
        assert(!reddb_wifi_send(session, input, mtu, 1) && !sends);
    }
    tick_cost = TICKS;
    assert(!reddb_wifi_send(session, input, mtu, MS) && !sends);
    tick_cost = 0;
    reset_on_tick = true;
    assert(reddb_wifi_send(session, input, mtu, MS) < 0 && !sends);
    session = reddb_wifi_open();
    assert(session);
    reject = true;
    assert(reddb_wifi_send(session, input, mtu, MS) < 0);
    reject = false;
    assert(reddb_wifi_send(session, input, mtu, MS) == mtu);
    send_cost = TICKS;
    assert(!reddb_wifi_send(session, input, mtu, MS));
    send_cost = 0;
    assert(reddb_wifi_send(session, input, mtu, MS) == mtu);
    enqueue();
    assert(!reddb_wifi_receive(session, out, mtu, 0));
    assert(reddb_wifi_receive(session, out, mtu - 1, MS) == -2 && !out[0]);
    assert(!reddb_wifi_receive(session, out, mtu, UINT32_MAX));
    assert(last_wait == 60 * configTICK_RATE_HZ);
    if (mesh) {
        test_mesh(session);
    } else {
        session = test_now(session);
    }

    enqueue();
    enqueue();
    out[0] = 0;
    reset_on_read = true;
    assert(reddb_wifi_receive(session, out, mtu, MS) < 0 && !out[0]);
    reset_on_read = false;
    enqueue();
    uint32_t next = reddb_wifi_open();
    assert(next && next != session);
    reddb_wifi_close(session);
    assert(!reddb_wifi_open());
    assert(reddb_wifi_send(session, input, mtu, MS) < 0);
    assert(reddb_wifi_receive(session, out, mtu, MS) < 0);
    assert(!reddb_wifi_receive(next, out, mtu, MS));
    enqueue();
    assert(reddb_wifi_receive(next, out, mtu, MS) == mtu && !memcmp(out, input, mtu));
    assert(reddb_wifi_send(next, input, mtu, MS) == mtu);
    reddb_wifi_close(next);
    assert(reddb_wifi_send(next, input, mtu, MS) < 0);
    assert(reddb_wifi_receive(next, out, mtu, MS) < 0);
    reddb_wifi_close(next);
    reddb_wifi_close(next + 1u);
    uint32_t reopened = reddb_wifi_open();
    assert(reopened && reopened != next);
    reddb_wifi_close(next);
    assert(reddb_wifi_send(reopened, input, mtu, MS) == mtu);
    reddb_wifi_close(reopened);
    printf("%s passed at %d Hz\n", argv[1], configTICK_RATE_HZ);
}
