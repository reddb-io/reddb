/* Makes each flush of the disk slower. Not for main. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdlib.h>
#include <unistd.h>
static unsigned delay(void) { static int d = -1; if (d < 0) { char *t = getenv("SLOW_US"); d = t ? atoi(t) : 0; } return d; }
int fdatasync(int fd) { static int (*real)(int); if (!real) real = dlsym(RTLD_NEXT, "fdatasync"); int r = real(fd); if (delay()) usleep(delay()); return r; }
int fsync(int fd) { static int (*real)(int); if (!real) real = dlsym(RTLD_NEXT, "fsync"); int r = real(fd); if (delay()) usleep(delay()); return r; }
