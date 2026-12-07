//   logger_thread (prio 10): persists history -> holds G.mtx for 30 ms of CPU work
//   hog_thread    (prio 25): medium-priority CPU burst (150 ms)
// Timeline per 500 ms: t=1 logger locks, t=5 hog preempts logger, t=10 sensor/actuator need the mutex.
//   Baseline : logger starved by hog -> actuator waits ~170 ms  (deadline miss)
//   Resolved : PRIO_INHERIT boosts logger to prio 30/40 -> mutex freed in ~25 ms

#include "edge_shared.hpp"

#include <chrono>
#include <cstdint>

namespace {

// RAII lock guard for raw POSIX pthread_mutex_t (compatible with QNX PRIO_INHERIT)
class PosixMutexGuard {
public:
    explicit PosixMutexGuard(pthread_mutex_t& mtx) noexcept : mtx_(mtx) {
        pthread_mutex_lock(&mtx_);
    }

    ~PosixMutexGuard() noexcept {
        pthread_mutex_unlock(&mtx_);
    }

    PosixMutexGuard(const PosixMutexGuard&) = delete;
    PosixMutexGuard& operator=(const PosixMutexGuard&) = delete;

private:
    pthread_mutex_t& mtx_;
};

} // namespace

extern "C" void* logger_thread(void* /*unused*/) {
    periodic_t p{};
    set_rt_prio(PRIO_LOGGER);
    periodic_init(&p, 1, 500);

    constexpr auto kFlashWriteDuration = std::chrono::microseconds(std::chrono::milliseconds(30));

    while (G.run) {
        periodic_wait(&p);
        PosixMutexGuard lock(G.mtx);
        burn_us(static_cast<uint32_t>(kFlashWriteDuration.count())); // simulated flash write of history while locked
    }

    return nullptr;
}

extern "C" void* hog_thread(void* /*unused*/) {
    if (!G.hog) {
        return nullptr;
    }

    periodic_t p{};
    set_rt_prio(PRIO_HOG);
    periodic_init(&p, 5, 500);

    constexpr auto kCpuBurstDuration = std::chrono::microseconds(std::chrono::milliseconds(150));

    while (G.run) {
        periodic_wait(&p);
        burn_us(static_cast<uint32_t>(kCpuBurstDuration.count())); // unrelated medium-priority work
    }

    return nullptr;
}