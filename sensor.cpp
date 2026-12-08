// Simulated soil probe (moisture, temp, NPK) + LoRaWAN-gateway uplink producer.
// Primitives: periodic timer (CLOCK_MONOTONIC + pulse), ring buffer, pthread_mutex,
//             MsgSendPulse for anomaly "interrupts".

#include "edge_shared.hpp"

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <random>
#include <sched.h>
#include <thread>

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

telem_t make_sample(uint16_t src, uint32_t seq, std::mt19937& rng) {
    std::uniform_int_distribution<int> moist_dist(0, 99);
    std::uniform_int_distribution<int> temp_dist(0, 59);
    std::uniform_int_distribution<int> npk_dist(0, 29);
    std::uniform_int_distribution<int> drought_dist(0, 79);

    telem_t s{};
    s.src = src;
    s.seq = seq;
    s.ts_ns = now_ns();
    s.moisture = 40.0 + static_cast<double>(moist_dist(rng)) / 10.0;  // 40..50 %
    s.temp_c   = 24.0 + static_cast<double>(temp_dist(rng)) / 10.0;
    s.npk      = 0.5  + static_cast<double>(npk_dist(rng)) / 100.0;

    if (seq % 5 == 0) {
        s.moisture = 20.0 + static_cast<double>(drought_dist(rng)) / 10.0; // drought event every 500 ms
    }
    if (seq % 37 == 36) {
        s.moisture = 999.0; // injected sensor fault
    }
    return s;
}

} // namespace

// ---- Concurrency problem #1: lost updates on the shared ring buffer ----
// Baseline : read-modify-write of head with NO lock (sched_yield widens the race window).
// Resolved : whole push protected by G.mtx.
extern "C" void ring_push(const telem_t* s) {
    if (G.resolved) {
        pthread_mutex_lock(&G.mtx);
    }

    const uint32_t i = G.head;
    if (!G.resolved) {
        std::this_thread::yield();
    }
    G.ring[i % RING_SZ] = *s;
    G.head = i + 1;

    if (G.resolved) {
        pthread_mutex_unlock(&G.mtx);
    }

    // Standard C++ atomic increment on G.produced (C++20 std::atomic_ref; fallback below if C++17)
#if __cpp_lib_atomic_ref >= 201806L
    std::atomic_ref<uint32_t>(G.produced).fetch_add(1, std::memory_order_seq_cst);
#else
    __atomic_fetch_add(&G.produced, 1, __ATOMIC_SEQ_CST);
#endif
}

extern "C" void* sensor_thread(void* /*unused*/) {
    periodic_t p{};
    uint32_t seq = 0;
    std::mt19937 rng{1};
    double last_good = 45.0;

    set_rt_prio(PRIO_SENSOR);
    periodic_init(&p, 10, 100); // T = 100 ms, first release at 10 ms

    while (G.run) {
        periodic_wait(&p);
        telem_t s = make_sample(SRC_SENSOR, seq++, rng);

        // Context-aware filter: reject physically impossible readings
        if (s.moisture < 0.0 || s.moisture > 100.0) {
            s.moisture = last_good;
        } else {
            last_good = s.moisture;
        }

        ring_push(&s);
        const bool anomaly = (s.moisture < MOIST_LOW);

        {
            PosixMutexGuard lock(G.mtx);
            G.latest = s;
            G.hb_sensor = now_ns();
            if (anomaly) {
                G.alarm = 1;
                G.alarm_sample = s;
                pthread_cond_signal(&G.cv); // wake hard-RT actuator (M2)
            }
        }

        if (anomaly && G.broker_coid >= 0) { // async anomaly notification to M3
            MsgSendPulse(G.broker_coid, SIGEV_PULSE_PRIO_INHERIT, PULSE_ANOMALY, static_cast<int>(s.seq));
        }
    }
    return nullptr;
}

// Second producer: LoRaWAN gateway uplink (same priority -> real contention on ring)
extern "C" void* lora_thread(void* /*unused*/) {
    periodic_t p{};
    uint32_t seq = 0;
    std::mt19937 rng{7};

    set_rt_prio(PRIO_SENSOR);
    periodic_init(&p, 10, 100);

    while (G.run) {
        periodic_wait(&p);
        telem_t s = make_sample(SRC_LORA, seq++, rng);
        s.moisture = 45.0; // LoRa probe only feeds the buffer
        ring_push(&s);
    }
    return nullptr;
}

// Delay-tolerant uplink: 1 Hz secure telemetry to the broker
extern "C" void* uplink_thread(void* /*unused*/) {
    periodic_t p{};
    req_t rq{};
    rep_t rp{};

    set_rt_prio(PRIO_UPLINK);
    periodic_init(&p, 300, 1000);

    while (G.run) {
        periodic_wait(&p);
        if (G.broker_coid < 0) {
            continue;
        }

        rq = req_t{};
        {
            PosixMutexGuard lock(G.mtx);
            rq.t = G.latest;
        }

        if (rq.t.src == 0) {
            continue;
        }

        rq.type = MSG_TELEMETRY;
        telem_seal(&rq.t);

        if (MsgSend(G.broker_coid, &rq, sizeof(rq), &rp, sizeof(rp)) == -1) {
            std::cerr << "[UPLINK] MsgSend: " << std::strerror(errno) << '\n';
        } else if (rp.status != 0) {
            std::cerr << "[UPLINK] broker rejected telemetry (status " << rp.status << ")\n";
        }
    }
    return nullptr;
}
