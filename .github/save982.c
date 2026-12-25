// Counts writes and flushes of a process by kind of file; with SAVE_NOSYNC=<path>, flushes do nothing while <path> exists.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

enum { DATA, LOG, OTHER, KINDS };
static const char *names[KINDS] = {"data", "log", "other"};
static atomic_ullong writes[KINDS], bytes[KINDS], write_ns[KINDS], syncs[KINDS], sync_ns[KINDS];
static char off_path[512];

static unsigned long long now(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1000000000ull + t.tv_nsec;
}

static int kind(int fd) {
    char link[64], name[1024];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, name, sizeof name - 1);
    if (n <= 0 || name[0] != '/') return -1;
    name[n] = 0;
    if (strstr(name, "wal")) return LOG;
    if (strstr(name, ".rdb")) return DATA;
    return strstr(name, "/dev/") ? -1 : OTHER;
}

#define REAL(name) \
    static __typeof__(name) *real; \
    if (!real) real = dlsym(RTLD_NEXT, #name)

#define COUNT(call, fd) \
    unsigned long long from = now(); \
    ssize_t done = call; \
    int k = done > 0 ? kind(fd) : -1; \
    if (k >= 0) { writes[k]++; bytes[k] += done; write_ns[k] += now() - from; } \
    return done

ssize_t write(int fd, const void *b, size_t n) { REAL(write); COUNT(real(fd, b, n), fd); }
ssize_t writev(int fd, const struct iovec *v, int n) { REAL(writev); COUNT(real(fd, v, n), fd); }
ssize_t pwrite64(int fd, const void *b, size_t n, off64_t o) { REAL(pwrite64); COUNT(real(fd, b, n, o), fd); }
ssize_t pwritev64(int fd, const struct iovec *v, int n, off64_t o) { REAL(pwritev64); COUNT(real(fd, v, n, o), fd); }

#define SYNC(fd) \
    int k = kind(fd); \
    unsigned long long from = now(); \
    int done = off_path[0] && access(off_path, F_OK) == 0 ? 0 : real(fd); \
    if (k >= 0) { syncs[k]++; sync_ns[k] += now() - from; } \
    return done

int fsync(int fd) { REAL(fsync); SYNC(fd); }
int fdatasync(int fd) { REAL(fdatasync); SYNC(fd); }

static void *report(void *to) {
    for (;;) {
        FILE *f = fopen("/dev/shm/save982.tmp", "w");
        if (f) {
            fprintf(f, "{");
            for (int k = 0; k < KINDS; k++)
                fprintf(f, "%s\"%s\":[%llu,%llu,%llu,%llu,%llu]", k ? "," : "", names[k], (unsigned long long)writes[k],
                        (unsigned long long)bytes[k], (unsigned long long)write_ns[k], (unsigned long long)syncs[k],
                        (unsigned long long)sync_ns[k]);
            fprintf(f, "}");
            fclose(f);
            rename("/dev/shm/save982.tmp", to);
        }
        usleep(100000);
    }
    return 0;
}

__attribute__((constructor)) static void begin(void) {
    const char *off = getenv("SAVE_NOSYNC"), *to = getenv("SAVE_COUNTS");
    if (off) snprintf(off_path, sizeof off_path, "%s", off);
    pthread_t t;
    if (to) pthread_create(&t, 0, report, strdup(to));
}
