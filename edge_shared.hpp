// edge_shared.hpp - state shared by the threads of Process 1 (edge_node)
#ifndef EDGE_SHARED_HPP
#define EDGE_SHARED_HPP
#include "common.hpp"

#define RING_SZ     256
#define LAT_MAX     4096
#define DEADLINE_MS 50          // D_actuator

// SCHED_FIFO priorities
#define PRIO_WDOG    42
#define PRIO_ACT     40
#define PRIO_SENSOR  30         // sensor + lora (same level on purpose -> race)
#define PRIO_HOG     25         // medium-priority CPU load (fault injection)
#define PRIO_UPLINK  15
#define PRIO_LOGGER  10         // low-priority history writer (fault injection)

struct edge_t {
    pthread_mutex_t mtx;
    pthread_cond_t  cv;
    volatile int    run;
    int             resolved;           // 0 = baseline, 1 = QNX resolution run
    int             hog;                // enable medium-priority CPU hog
    int             broker_coid;

    telem_t         ring[RING_SZ];
    volatile uint32_t head;             // written by 2 producers
    volatile uint32_t produced;         // atomic truth counter

    int             alarm;
    telem_t         alarm_sample, latest;

    volatile uint64_t hb_sensor;
    uint32_t        wd_trips;

    uint32_t        act_count, misses, lat_n;
    uint64_t        lat_sum_ns, lat_max_ns, wcet_ns;
    uint64_t        lat_ns[LAT_MAX];
};

extern edge_t G;

void  ring_push(const telem_t *s);
void *sensor_thread(void *);    // M1
void *lora_thread(void *);      // M1
void *uplink_thread(void *);    // M1 -> M3
void *actuator_thread(void *);  // M2
void *watchdog_thread(void *);  // M2
void *logger_thread(void *);    // M4 fault injection
void *hog_thread(void *);       // M4 fault injection

#endif