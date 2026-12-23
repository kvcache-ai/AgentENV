/* Linux guest. Build with cc -O2 -static free-page-reporting.c -o probe. */
#define _GNU_SOURCE
#include <sched.h>
#include <stdio.h>
#include <sys/mman.h>
#include <time.h>
#include <unistd.h>

static double ms(clockid_t clock) {
    struct timespec ts;
    if (clock_gettime(clock, &ts)) _exit(1);
    return ts.tv_sec * 1000.0 + ts.tv_nsec / 1e6;
}

int main(void) {
    const size_t size = 256UL << 20;
    cpu_set_t cpu;
    CPU_ZERO(&cpu);
    CPU_SET(0, &cpu);
    if (sched_setaffinity(0, sizeof cpu, &cpu) || sysconf(_SC_PAGESIZE) != 4096)
        return 1;

    puts("round,phase,wall_ms,cpu_ms");
    for (int i = 0; i < 6; i++) {
        if (i && sleep(4)) return 1;  /* Give the guest time to report free pages. */
        for (int j = 0; j < 2; j++) {
            void *p = mmap(NULL, size, PROT_READ | PROT_WRITE,
                           MAP_ANONYMOUS | MAP_PRIVATE, -1, 0);
            if (p == MAP_FAILED || madvise(p, size, MADV_NOHUGEPAGE)) return 1;
            double wall = ms(CLOCK_MONOTONIC);
            double cpu_ms = ms(CLOCK_PROCESS_CPUTIME_ID);
            for (size_t k = 0; k < size; k += 4096)
                ((volatile unsigned char *)p)[k] = 1;
            cpu_ms = ms(CLOCK_PROCESS_CPUTIME_ID) - cpu_ms;
            wall = ms(CLOCK_MONOTONIC) - wall;
            if (munmap(p, size)) return 1;
            printf("%d,%s,%.3f,%.3f\n", i, j ? "immediate" : i ? "after_idle" : "cold", wall, cpu_ms);
            fflush(stdout);
        }
    }
    return 0;
}
