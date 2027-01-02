#pragma once

#include <assert.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#define pdTRUE 1

typedef struct {
    size_t slots, size, used;
    uint8_t *data;
} StaticQueue_t;
typedef StaticQueue_t *QueueHandle_t;

static inline QueueHandle_t xQueueCreateStatic(size_t slots, size_t size, uint8_t *data,
                                               StaticQueue_t *queue)
{
    *queue = (StaticQueue_t){slots, size, 0, data};
    return queue;
}

static inline int xQueueSend(QueueHandle_t queue, const void *item, uint32_t wait)
{
    assert(wait == 0);
    if (queue->used == queue->slots) {
        return 0;
    }
    memcpy(queue->data + queue->used++ * queue->size, item, queue->size);
    return pdTRUE;
}

void host_wait(uint32_t ticks);

static inline int xQueueReceive(QueueHandle_t queue, void *item, uint32_t wait)
{
    if (wait && !queue->used) {
        host_wait(wait);
    }
    if (!queue->used) {
        return 0;
    }
    memcpy(item, queue->data, queue->size);
    memmove(queue->data, queue->data + queue->size, --queue->used * queue->size);
    return pdTRUE;
}
