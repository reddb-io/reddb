#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

// Linux x86-64 benchmark shim. The real sync is always issued, including
// before initialization. Sample the shared counters while the client is idle.
static uint64_t *counters;
__attribute__((constructor)) static void init_counters(void) {
    const char *path = getenv("KV_BENCH_SYNC_COUNTER");
    if (!path) return;
    int fd = open(path, O_RDWR);
    if (fd == -1) _exit(125);
    void *memory = mmap(NULL, 24, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (memory == MAP_FAILED) _exit(125);
    close(fd);
    counters = memory;
}

static uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t) ts.tv_sec * 1000000000 + ts.tv_nsec;
}

static int timed_sync(int fd, long number) {
    if (!counters) return syscall(number, fd);
    uint64_t start = now_ns();
    int result = syscall(number, fd);
    int saved = errno;
    __atomic_fetch_add(&counters[0], 1, __ATOMIC_RELAXED);
    __atomic_fetch_add(&counters[1], now_ns() - start, __ATOMIC_RELAXED);
    if (result == -1) __atomic_fetch_add(&counters[2], 1, __ATOMIC_RELAXED);
    errno = saved;
    return result;
}

int fsync(int fd) { return timed_sync(fd, SYS_fsync); }
int fdatasync(int fd) { return timed_sync(fd, SYS_fdatasync); }
