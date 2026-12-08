// edge_main.cpp - Process 1 (edge_node) integration: M1 sensor threads + M2 actuator/watchdog + M4 injectors.
// Usage: ./edge_node --mode baseline|resolved [--secs 20] [--nohog] [--multicpu]

#include "edge_shared.hpp"

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <string>
#include <string_view>
#include <sys/dispatch.h>
#include <thread>
#include <vector>

edge_t G{};

int main(int argc, char** argv) {
    int secs = 20;
    bool onecpu = true;

    // Zero-initialize global shared state (preserving C struct layout compatibility)
    std::memset(&G, 0, sizeof(G));
    G.hog = 1;

    // Parse CLI arguments safely using std::string_view
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg{argv[i]};
        if (arg == "--mode" && i + 1 < argc) {
            G.resolved = (std::string_view{argv[++i]} == "resolved") ? 1 : 0;
        } else if (arg == "--secs" && i + 1 < argc) {
            secs = std::stoi(argv[++i]);
        } else if (arg == "--nohog") {
            G.hog = 0;
        } else if (arg == "--multicpu") {
            onecpu = false;
        }
    }

    const std::string mode = G.resolved ? "resolved" : "baseline";
    G.run = 1;

    // Pin everything to CPU 0 so inversion is reproducible regardless of VM core count.
    g_pin_cpu0 = onecpu ? 1 : 0; // each thread pins itself inside set_rt_prio()
    set_rt_prio(20);

    // QNX mutexes default to PRIO_INHERIT, so the baseline must opt OUT explicitly.
    // Using raw pthread_mutex_t inside G directly so existing thread functions remain compatible.
    pthread_mutexattr_t ma;
    pthread_mutexattr_init(&ma);
    pthread_mutexattr_setprotocol(&ma, G.resolved ? PTHREAD_PRIO_INHERIT : PTHREAD_PRIO_NONE);
    pthread_mutex_init(&G.mtx, &ma);
    pthread_mutexattr_destroy(&ma);
    pthread_cond_init(&G.cv, nullptr);

    G.broker_coid = name_open(BROKER_NAME, 0);
    if (G.broker_coid < 0) {
        std::cerr << "[MAIN] broker not found - running standalone\n";
    }

    std::cout << "edge_node: mode=" << mode
              << " secs=" << secs
              << " cpu0-only=" << (onecpu ? 1 : 0)
              << " hog=" << G.hog
              << " broker=" << (G.broker_coid >= 0 ? "yes" : "no") << '\n';

    // Launch worker threads using std::thread
    using ThreadFn = void* (*)(void*);
    const std::vector<ThreadFn> thread_funcs = {
        actuator_thread, watchdog_thread, sensor_thread,
        lora_thread,     uplink_thread,   hog_thread,
        logger_thread
    };

    std::vector<std::thread> threads;
    threads.reserve(thread_funcs.size());
    for (auto fn : thread_funcs) {
        threads.emplace_back(fn, nullptr);
    }

    std::this_thread::sleep_for(std::chrono::seconds(secs));

    // Signal shutdown and wake all threads waiting on the condition variable
    pthread_mutex_lock(&G.mtx);
    G.run = 0;
    pthread_cond_broadcast(&G.cv);
    pthread_mutex_unlock(&G.mtx);

    for (auto& t : threads) {
        if (t.joinable()) {
            t.join();
        }
    }

    // Print summary metrics
    std::cout << "\n===== RESULT (" << mode << ") =====\n"
              << "ring pushes (atomic)   : " << G.produced << '\n'
              << "ring head              : " << G.head << '\n'
              << "LOST UPDATES (race)    : " << (G.produced - G.head) << '\n'
              << "actuator activations   : " << G.act_count << '\n'
              << "deadline misses (>" << DEADLINE_MS << "ms): " << G.misses << '\n';

    std::cout << std::fixed << std::setprecision(2);
    if (G.act_count > 0) {
        const double avg_ms = static_cast<double>(G.lat_sum_ns) / static_cast<double>(G.act_count) / 1e6;
        const double max_ms = static_cast<double>(G.lat_max_ns) / 1e6;
        std::cout << "response avg/max       : " << avg_ms << " / " << max_ms << " ms\n";
    }

    std::cout << std::setprecision(3)
              << "actuator WCET (C_i)    : " << (static_cast<double>(G.wcet_ns) / 1e6) << " ms\n"
              << "watchdog trips         : " << G.wd_trips << '\n';

    // Write latency CSV using RAII std::ofstream
    const std::string fname = "latency_" + mode + ".csv";
    if (std::ofstream out{fname}; out.is_open()) {
        out << "n,response_ms\n" << std::fixed << std::setprecision(3);
        for (int i = 0; i < static_cast<int>(G.lat_n); ++i) {
            out << i << ',' << (static_cast<double>(G.lat_ns[i]) / 1e6) << '\n';
        }
        std::cout << "latency log written to " << fname << '\n';
    }

    // Cleanup synchronization primitives
    if (G.broker_coid >= 0) {
        name_close(G.broker_coid);
    }
    pthread_cond_destroy(&G.cv);
    pthread_mutex_destroy(&G.mtx);

    return 0;
}