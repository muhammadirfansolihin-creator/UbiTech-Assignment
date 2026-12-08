// Highest-priority SCHED_FIFO thread, condition variable wake-up, WCET logging, watchdog.
// Deadline: sample timestamp -> valve command <= DEADLINE_MS.

#include "edge_shared.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>

namespace {

// RAII unique-lock wrapper for raw POSIX pthread_mutex_t (compatible with pthread_cond_wait
// and QNX PRIO_INHERIT).
class PosixUniqueLock {
public:
    explicit PosixUniqueLock(pthread_mutex_t& mtx) noexcept : mtx_(mtx) {
        lock();
    }

    ~PosixUniqueLock() noexcept {
        if (owns_) {
            pthread_mutex_unlock(&mtx_);
        }
    }

    void lock() noexcept {
        if (!owns_) {
            pthread_mutex_lock(&mtx_);
            owns_ = true;
        }
    }

    void unlock() noexcept {
        if (owns_) {
            pthread_mutex_unlock(&mtx_);
            owns_ = false;
        }
    }

    pthread_mutex_t* native_handle() noexcept { return &mtx_; }

    PosixUniqueLock(const PosixUniqueLock&) = delete;
    PosixUniqueLock& operator=(const PosixUniqueLock&) = delete;

private:
    pthread_mutex_t& mtx_;
    bool owns_ = false;
};

} // namespace

extern "C" void* actuator_thread(void* /*unused*/) {
    set_rt_prio(PRIO_ACT);

    PosixUniqueLock lock(G.mtx);
    while (G.run) {
        // On wake-up the mutex must be re-acquired: if a low-priority thread holds it
        // this is where priority inversion bites (baseline) or is bounded (PRIO_INHERIT).
        while (G.run && !G.alarm) {
            pthread_cond_wait(&G.cv, lock.native_handle());
        }
        if (!G.run) {
            break;
        }

        const telem_t s = G.alarm_sample;
        G.alarm = 0;
        lock.unlock();

        // ---- control law (fuzzy-style rule from the edge soil-fertility node) ----
        const uint64_t t0 = now_ns();
        {
            const double deficit = MOIST_LOW - s.moisture;                   // how dry
            volatile int valve_open_ms = static_cast<int>(deficit * 100.0);  // longer irrigation if drier
            (void)valve_open_ms;
            burn_us(300);                                                    // ~C_actuator
        }
        const uint64_t t1 = now_ns();

        const uint64_t exec_ns = t1 - t0;
        const uint64_t resp_ns = t1 - s.ts_ns; // end-to-end response

        G.wcet_ns = std::max(G.wcet_ns, exec_ns);
        G.act_count++;
        G.lat_sum_ns += resp_ns;
        G.lat_max_ns = std::max(G.lat_max_ns, resp_ns);

        if (G.lat_n < LAT_MAX) {
            G.lat_ns[G.lat_n++] = resp_ns;
        }

        constexpr auto kDeadlineNs = static_cast<uint64_t>(
            std::chrono::nanoseconds(std::chrono::milliseconds(DEADLINE_MS)).count()
        );

        if (resp_ns > kDeadlineNs) {
            G.misses++;
            std::cerr << std::fixed << std::setprecision(1)
                      << "[ACT] seq=" << s.seq
                      << " response=" << (static_cast<double>(resp_ns) / 1e6) << " ms"
                      << "  DEADLINE MISS (D=" << DEADLINE_MS << " ms)\n";
        }

        lock.lock();
    }

    return nullptr;
}

extern "C" void* watchdog_thread(void* /*unused*/) {
    periodic_t p{};
    set_rt_prio(PRIO_WDOG);
    periodic_init(&p, 500, 200);

    constexpr auto kStaleThresholdNs = static_cast<uint64_t>(
        std::chrono::nanoseconds(std::chrono::milliseconds(300)).count()
    );

    while (G.run) {
        periodic_wait(&p);
        const uint64_t now = now_ns();
        const uint64_t hb = G.hb_sensor;

        if (hb != 0 && (now - hb) > kStaleThresholdNs) {
            G.wd_trips++;
            std::cerr << std::fixed << std::setprecision(0)
                      << "[WDOG] sensor heartbeat stale " << (static_cast<double>(now - hb) / 1e6)
                      << " ms -> FAIL-SAFE: valve CLOSED\n";
        }
    }

    return nullptr;
}