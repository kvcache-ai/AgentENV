/* Run once inside a disposable guest, before either side of the benchmark. */
#define _GNU_SOURCE
#include <sched.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <time.h>
#include <unistd.h>

static uint64_t tick(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts)) abort();
    return (uint64_t)ts.tv_sec * 1000000000ULL + ts.tv_nsec;
}

int main(void) {
    const size_t bytes = 512UL << 20;
    const long stride = sysconf(_SC_PAGESIZE);
    if (stride != 4096) return 2;

    cpu_set_t mask;
    CPU_ZERO(&mask);
    CPU_SET(0, &mask);
    if (sched_setaffinity(0, sizeof(mask), &mask)) return 3;

    uint64_t start = tick();
    unsigned char *p = mmap(NULL, bytes, PROT_READ | PROT_WRITE,
                            MAP_ANONYMOUS | MAP_PRIVATE, -1, 0);
    if (p == MAP_FAILED || madvise(p, bytes, MADV_NOHUGEPAGE)) return 4;
    for (size_t i = 0; i < bytes; i += stride) {
        ((volatile unsigned char *)p)[i] = 1;
    }

    struct rusage u;
    if (getrusage(RUSAGE_SELF, &u) || munmap(p, bytes)) return 5;
    if (u.ru_maxrss < 511 * 1024 || u.ru_minflt < 130000) return 6;
    printf("%llu %ld %ld\n", (unsigned long long)(tick() - start),
           u.ru_maxrss, u.ru_minflt);
    return 0;
}
