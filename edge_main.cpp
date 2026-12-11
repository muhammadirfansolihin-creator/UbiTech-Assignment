// edge_main.cpp - Process 1 (edge_node) integration: M1 sensor threads + M2 actuator/watchdog + M4 injectors.
// Usage: ./edge_node --mode baseline|resolved [--secs 20] [--nohog] [--multicpu]
#include "edge_shared.hpp"
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <unistd.h>
#include <sys/dispatch.h>

edge_t G;

int main(int argc, char **argv)
{
    int secs = 20, onecpu = 1, i;
    pthread_mutexattr_t ma;
    pthread_t th[8];
    void *(*fn[8])(void *) = { actuator_thread, watchdog_thread, sensor_thread, lora_thread,
                               uplink_thread, hog_thread, logger_thread, nullptr };

    std::memset(&G, 0, sizeof G);
    G.hog = 1;
    for (i = 1; i < argc; i++) {
        if (!std::strcmp(argv[i], "--mode") && i + 1 < argc) G.resolved = !std::strcmp(argv[++i], "resolved");
        else if (!std::strcmp(argv[i], "--secs") && i + 1 < argc) secs = std::atoi(argv[++i]);
        else if (!std::strcmp(argv[i], "--nohog")) G.hog = 0;
        else if (!std::strcmp(argv[i], "--multicpu")) onecpu = 0;
    }
    const char *mode = G.resolved ? "resolved" : "baseline";
    G.run = 1;

    // Pin every RT thread to CPU 0 (done inside set_rt_prio) so inversion is reproducible.
    g_pin_cpu0 = onecpu;
    set_rt_prio(20);

    // Enable priority inheritance explicitly on an error-checking mutex in resolved mode.
    pthread_mutexattr_init(&ma);
    pthread_mutexattr_settype(&ma, PTHREAD_MUTEX_ERRORCHECK);
    int proto_rc = pthread_mutexattr_setprotocol(&ma, G.resolved ? PTHREAD_PRIO_INHERIT : PTHREAD_PRIO_NONE);
    if (proto_rc != 0) {
        std::fprintf(stderr, "[MAIN] pthread_mutexattr_setprotocol failed: %s\n", std::strerror(proto_rc));
    }
    int mtx_rc = pthread_mutex_init(&G.mtx, &ma);
    if (mtx_rc != 0) {
        std::fprintf(stderr, "[MAIN] pthread_mutex_init failed: %s\n", std::strerror(mtx_rc));
    }
    pthread_mutexattr_destroy(&ma);
    pthread_cond_init(&G.cv, nullptr);

    G.broker_coid = name_open(BROKER_NAME, 0);
    if (G.broker_coid < 0) std::fprintf(stderr, "[MAIN] broker not found - running standalone\n");

    std::printf("edge_node [build %s %s]: mode=%s secs=%d cpu0-only=%d hog=%d broker=%s\n",
                __DATE__, __TIME__, mode, secs, onecpu, G.hog, G.broker_coid >= 0 ? "yes" : "no");

    g_epoch_ns = now_ns() + 300000000ull;   // all timers are phased from this instant

    for (i = 0; fn[i]; i++) pthread_create(&th[i], nullptr, fn[i], nullptr);

    sleep(secs);

    pthread_mutex_lock(&G.mtx);
    G.run = 0;
    pthread_cond_broadcast(&G.cv);
    pthread_mutex_unlock(&G.mtx);
    for (i = 0; fn[i]; i++) pthread_join(th[i], nullptr);

    std::printf("\n===== RESULT (%s) =====\n", mode);
    std::printf("ring pushes (atomic)   : %u\n", G.produced);
    std::printf("ring head              : %u\n", G.head);
    std::printf("LOST UPDATES (race)    : %u\n", G.produced - G.head);
    std::printf("actuator activations   : %u\n", G.act_count);
    std::printf("deadline misses (>%dms): %u\n", DEADLINE_MS, G.misses);
    if (G.act_count)
        std::printf("response avg/max       : %.2f / %.2f ms\n",
                    G.lat_sum_ns / static_cast<double>(G.act_count) / 1e6, G.lat_max_ns / 1e6);
    std::printf("actuator WCET (C_i)    : %.3f ms\n", G.wcet_ns / 1e6);
    std::printf("watchdog trips         : %u\n", G.wd_trips);

    char fname[64];
    std::snprintf(fname, sizeof fname, "latency_%s.csv", mode);
    std::FILE *f = std::fopen(fname, "w");
    if (f) {
        std::fprintf(f, "n,response_ms\n");
        for (i = 0; i < static_cast<int>(G.lat_n); i++) std::fprintf(f, "%d,%.3f\n", i, G.lat_ns[i] / 1e6);
        std::fclose(f);
        std::printf("latency log written to %s\n", fname);
    }
    return 0;
}