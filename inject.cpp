#include "edge_shared.hpp"
#include <cstdio>

#define DIAG_CYCLES 6

void *logger_thread(void *)
{
    periodic_t p;
    int n = 0;
    set_rt_prio(PRIO_LOGGER);
    periodic_init(&p, 1, 500);
    while (G.run) {
        periodic_wait(&p);
        pthread_mutex_lock(&G.mtx);
        uint64_t t_lock = now_ns();
        burn_us(15000);                 // simulated flash write of history while locked
        uint64_t t_done = now_ns();
        pthread_mutex_unlock(&G.mtx);
        if (n++ < DIAG_CYCLES)
            std::fprintf(stderr, "[LOG] locked @%.1f ms, held %.1f ms\n",
                         (static_cast<int64_t>(t_lock) - static_cast<int64_t>(g_epoch_ns)) / 1e6,
                         (t_done - t_lock) / 1e6);
    }
    return nullptr;
}

void *hog_thread(void *)
{
    periodic_t p;
    int n = 0;
    if (!G.hog) return nullptr;
    set_rt_prio(PRIO_HOG);
    periodic_init(&p, 5, 500);
    while (G.run) {
        periodic_wait(&p);
        uint64_t h0 = now_ns();
        burn_us(150000);                // unrelated medium-priority work
        if (n++ < DIAG_CYCLES)
            std::fprintf(stderr, "[HOG] ran @%.1f ms for %.1f ms\n",
                         (static_cast<int64_t>(h0) - static_cast<int64_t>(g_epoch_ns)) / 1e6,
                         (now_ns() - h0) / 1e6);
    }
    return nullptr;
}