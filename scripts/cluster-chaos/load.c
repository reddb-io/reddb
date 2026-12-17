// Saturate both cores for ten seconds. Measure the whole cgroup, including RedDB.
#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static double now(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec + t.tv_nsec * 1e-9;
}

struct sample {
    long long usec, periods, throttled;
};

static struct sample sample_cpu(void) {
    struct sample result = {-1, -1, -1};
    FILE *f = fopen("/sys/fs/cgroup/cpu.stat", "r");
    if (!f) return result;
    char field[64];
    long long value;
    while (fscanf(f, "%63s %lld", field, &value) == 2) {
        if (!strcmp(field, "usage_usec")) result.usec = value;
        if (!strcmp(field, "nr_periods")) result.periods = value;
        if (!strcmp(field, "nr_throttled")) result.throttled = value;
    }
    fclose(f);
    return result;
}

int main(void) {
    double start = now();
    struct sample initial = sample_cpu();
    if (initial.usec < 0 || initial.periods < 0 || initial.throttled < 0) return 1;
    for (int i = 0; i < 2; i++) {
        pid_t child = fork();
        if (child < 0) return 1;
        if (child == 0) {
            volatile unsigned x = (unsigned)i;
            while (now() < start + 10) {
                for (unsigned j = 0; j < 100000; j++) x = x * 1664525u + 1013904223u;
            }
            _exit(0);
        }
    }
    puts("running");
    fflush(stdout);
    for (int i = 0; i < 2; i++) {
        int status;
        if (wait(&status) < 0 || !WIFEXITED(status) || WEXITSTATUS(status)) return 1;
    }
    struct sample final = sample_cpu();
    if (final.usec < initial.usec || final.periods < initial.periods ||
        final.throttled < initial.throttled) return 1;
    double elapsed = now() - start;
    printf("%.6f %.6f %lld %lld\n", elapsed, (final.usec - initial.usec) / 1e6 / elapsed,
           final.periods - initial.periods, final.throttled - initial.throttled);
    return 0;
}
