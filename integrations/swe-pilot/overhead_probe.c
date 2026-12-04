#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <inttypes.h>
#include <spawn.h>
#include <stdint.h>
#include <stdio.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

extern char **environ;

static int monotonic_ns(uint64_t *value)
{
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now) == -1)
        return -1;
    *value = (uint64_t)now.tv_sec * UINT64_C(1000000000) + (uint64_t)now.tv_nsec;
    return 0;
}

int main(int argc, char **argv)
{
    uint64_t start_ns, end_ns;
    pid_t child;
    int status;

    if (argc < 2) {
        fputs("Usage: swe-overhead-probe COMMAND [ARG ...]\n", stderr);
        return 125;
    }
    if (monotonic_ns(&start_ns) == -1) {
        perror("clock_gettime");
        return 125;
    }
    int error = posix_spawnp(&child, argv[1], NULL, NULL, argv + 1, environ);
    if (error != 0) {
        errno = error;
        perror("posix_spawnp");
        return 125;
    }
    while (waitpid(child, &status, 0) == -1) {
        if (errno == EINTR)
            continue;
        perror("waitpid");
        return 125;
    }
    if (monotonic_ns(&end_ns) == -1) {
        perror("clock_gettime");
        return 125;
    }
    if (dprintf(STDERR_FILENO, "\nSWE-OVERHEAD-PROBE %" PRIu64 " %" PRIu64 "\n",
                start_ns, end_ns) < 0)
        return 125;
    if (WIFEXITED(status))
        return WEXITSTATUS(status);
    if (WIFSIGNALED(status))
        return 128 + WTERMSIG(status);
    return 125;
}
