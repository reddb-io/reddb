#pragma once

#include <stdint.h>

#ifndef configTICK_RATE_HZ
#define configTICK_RATE_HZ 100
#endif

typedef uint32_t TickType_t;
typedef uint64_t TimeOut_t;

void vTaskSetTimeOutState(TimeOut_t *timeout);
int xTaskCheckForTimeOut(TimeOut_t *timeout, TickType_t *remaining);
