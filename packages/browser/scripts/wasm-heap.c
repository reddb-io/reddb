#include <stddef.h>
#include <stdint.h>

void *__real_sbrk(intptr_t increment);

void *__wrap_sbrk(intptr_t increment) {
    static size_t spare;
    const size_t page = 65536;
    const size_t batch = 16 * page;
    if (increment < 0 || increment % page != 0) return __real_sbrk(increment);

    uintptr_t base = (uintptr_t)__real_sbrk(0) - spare;
    if ((size_t)increment > spare) {
        size_t need = increment - spare;
        size_t extra = need < batch ? batch : need;
        if (__real_sbrk(extra) == (void *)-1) {
            if (need == extra || __real_sbrk(need) == (void *)-1) return (void *)-1;
            extra = need;
        }
        spare += extra;
    }
    spare -= increment;
    return (void *)base;
}
