// Highest-priority SCHED_FIFO thread, condition variable wake-up, WCET logging, watchdog.
// Deadline: sample timestamp -> valve command <= DEADLINE_MS.
#include "edge_shared.hpp"
#include <cstdio>

void *actuator_thread(void *)
{
    set_rt_prio(PRIO_ACT);

    pthread_mutex_lock(&G.mtx);
    while (G.run) {
        // On wake-up the mutex must be re-acquired: if a low-priority thread holds it
        // this is where priority inversion bites (baseline) or is bounded (PRIO_INHERIT).
        while (G.run && !G.alarm) pthread_cond_wait(&G.cv, &G.mtx);
        if (!G.run) break;
        telem_t s = G.alarm_sample;
        G.alarm = 0;
        pthread_mutex_unlock(&G.mtx);

        // ---- control law (fuzzy-style rule from the edge soil-fertility node) ----
        uint64_t t0 = now_ns();
        {
            double deficit = MOIST_LOW - s.moisture;                   // how dry
            volatile int valve_open_ms = static_cast<int>(deficit * 100.0);
            (void)valve_open_ms;
            burn_us(300);                                              // ~C_actuator
        }
        uint64_t t1 = now_ns();

        uint64_t resp = t1 - s.ts_ns;                                  // end-to-end response
        if (t1 - t0 > G.wcet_ns) G.wcet_ns = t1 - t0;
        G.act_count++;
        G.lat_sum_ns += resp;
        if (resp > G.lat_max_ns) G.lat_max_ns = resp;
        if (G.lat_n < LAT_MAX) G.lat_ns[G.lat_n++] = resp;
        if (resp > static_cast<uint64_t>(DEADLINE_MS) * 1000000ull) {
            G.misses++;
            std::fprintf(stderr, "[ACT] seq=%u response=%.1f ms  DEADLINE MISS (D=%d ms)\n",
                         s.seq, resp / 1e6, DEADLINE_MS);
        }

        pthread_mutex_lock(&G.mtx);
    }
    pthread_mutex_unlock(&G.mtx);
    return nullptr;
}

void *watchdog_thread(void *)
{
    periodic_t p;
    set_rt_prio(PRIO_WDOG);
    periodic_init(&p, 500, 200);
    while (G.run) {
        periodic_wait(&p);
        uint64_t n = now_ns();
        uint64_t hb = G.hb_sensor;
        if (hb && n - hb > 300000000ull) {
            G.wd_trips++;
            std::fprintf(stderr, "[WDOG] sensor heartbeat stale %.0f ms -> FAIL-SAFE: valve CLOSED\n",
                         (n - hb) / 1e6);
        }
    }
    return nullptr;
}