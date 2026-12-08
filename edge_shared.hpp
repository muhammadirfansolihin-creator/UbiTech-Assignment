// edge_shared.hpp - state shared by the threads of Process 1 (edge_node)
#pragma once

#include "common.hpp"

#include <cstddef>
#include <cstdint>
#include <pthread.h>
#include <type_traits>

inline constexpr std::size_t RING_SZ     = 256;
inline constexpr std::size_t LAT_MAX     = 4096;
inline constexpr int         DEADLINE_MS = 50; // D_actuator

// SCHED_FIFO priorities
enum RtPrio : int {
    PRIO_WDOG   = 42,
    PRIO_ACT    = 40,
    PRIO_SENSOR = 30, // sensor + lora (same level on purpose -> race)
    PRIO_HOG    = 25, // medium-priority CPU load (fault injection)
    PRIO_UPLINK = 15,
    PRIO_LOGGER = 10  // low-priority history writer (fault injection)
};

struct edge_t {
    pthread_mutex_t   mtx;
    pthread_cond_t    cv;
    volatile int      run;
    int               resolved;    // 0 = baseline, 1 = QNX resolution run
    int               hog;         // enable medium-priority CPU hog
    int               broker_coid;

    telem_t           ring[RING_SZ];
    volatile uint32_t head;        // written by 2 producers
    volatile uint32_t produced;    // atomic truth counter

    int               alarm;
    telem_t           alarm_sample;
    telem_t           latest;

    volatile uint64_t hb_sensor;
    uint32_t          wd_trips;

    uint32_t          act_count;
    uint32_t          misses;
    uint32_t          lat_n;
    uint64_t          lat_sum_ns;
    uint64_t          lat_max_ns;
    uint64_t          wcet_ns;
    uint64_t          lat_ns[LAT_MAX];
};

static_assert(std::is_standard_layout_v<edge_t>, "edge_t must remain standard-layout for POSIX/C interop");

extern edge_t G;

#ifdef __cplusplus
extern "C" {
#endif

void  ring_push(const telem_t* s);
void* sensor_thread(void*);    // M1
void* lora_thread(void*);      // M1
void* uplink_thread(void*);    // M1 -> M3
void* actuator_thread(void*);  // M2
void* watchdog_thread(void*);  // M2
void* logger_thread(void*);    // M4 fault injection
void* hog_thread(void*);       // M4 fault injection

#ifdef __cplusplus
}
#endif