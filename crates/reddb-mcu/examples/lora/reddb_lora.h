#ifndef REDDB_LORA_H
#define REDDB_LORA_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct reddb_lora reddb_lora;
typedef int (*reddb_lora_reserve)(void *policy, uint32_t airtime_us);

enum {
    REDDB_LORA_MAX_PACKET = 255,
    REDDB_LORA_OK = 0,
    REDDB_LORA_INVALID = 1,
    REDDB_LORA_SIZE = 2,
    REDDB_LORA_FULL = 3,
    REDDB_LORA_EMPTY = 4,
    REDDB_LORA_DEFERRED = 5
};

int reddb_lora_enqueue(reddb_lora *link, const uint8_t *packet, size_t length);
int reddb_lora_flush(reddb_lora *link);
int reddb_lora_cancel(reddb_lora *link);
int reddb_lora_receive(reddb_lora *link, uint8_t *out, size_t capacity, size_t *length,
                       uint16_t timeout_ms);

#ifdef __cplusplus
}

class SX1262;

struct reddb_lora {
    SX1262 &radio;
    const size_t packet_limit;
    const reddb_lora_reserve reserve;
    void *const policy;
    size_t pending_size = 0;
    uint8_t pending[REDDB_LORA_MAX_PACKET] = {};
};
#endif

#endif
