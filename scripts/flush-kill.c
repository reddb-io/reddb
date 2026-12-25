// Ends the process right before it flushes a file whose name contains the text in the file $FLUSH_TRIGGER.
#define _GNU_SOURCE
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

static void look(int fd) {
    const char *trigger = getenv("FLUSH_TRIGGER");
    char want[64] = {0}, link[64], path[4096] = {0};
    if (!trigger) return;
    int file = open(trigger, O_RDONLY | O_CLOEXEC);
    if (file < 0) return;
    ssize_t size = read(file, want, sizeof want - 1);
    close(file);
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    if (size <= 0 || readlink(link, path, sizeof path - 1) < 0 || !strstr(path, want)) return;
    unlink(trigger);
    dprintf(2, "flush-kill: ends before the flush of %s\n", path);
    kill(getpid(), SIGKILL);
    for (;;) pause();
}

int fsync(int fd) { look(fd); return syscall(SYS_fsync, fd); }
int fdatasync(int fd) { look(fd); return syscall(SYS_fdatasync, fd); }
