// common.hpp - shared by all processes (smart irrigation edge node)
#ifndef COMMON_HPP
#define COMMON_HPP
#include <cstdint>
#include <ctime>
#include <pthread.h>
#include <sys/neutrino.h>
#include <sys/siginfo.h>

#define BROKER_NAME "agri_broker"
#define SECRET      0xA9C15EEDu
#define BATCH_MAX   16
#define MOIST_LOW   30.0          // % volumetric water content: irrigate below this

enum { SRC_SENSOR = 1, SRC_LORA = 2, SRC_CLIENT = 3 };
enum { MSG_TELEMETRY = 1, MSG_SUBSCRIBE = 2, MSG_GET_BATCH = 3 };

#define PULSE_TIMER   (_PULSE_CODE_MINAVAIL + 1)
#define PULSE_ANOMALY (_PULSE_CODE_MINAVAIL + 2)   // edge_node -> broker
#define PULSE_ALERT   (_PULSE_CODE_MINAVAIL + 3)   // broker -> client (MsgDeliverEvent)

// 48 bytes, no hidden padding. checksum covers everything before it.
struct telem_t {
    uint16_t src, pad;
    uint32_t seq;
    double   moisture, temp_c, npk;
    uint64_t ts_ns;
    uint32_t token, checksum;
};

struct req_t { uint16_t type; telem_t t; struct sigevent ev; };
struct rep_t { int32_t status; uint32_t count; telem_t batch[BATCH_MAX]; };

struct periodic_t { int chid, coid; timer_t tid; uint64_t next_ns, period_ns; };

extern uint64_t g_epoch_ns;   // common time origin for all periodic timers (0 = none)
extern int      g_pin_cpu0;   // 1 = every set_rt_prio() caller pins itself to CPU 0

uint64_t now_ns();
void     burn_us(unsigned us);            // wall-clock busy loop
int      set_rt_prio(int prio);           // SCHED_FIFO for calling thread
void     telem_seal(telem_t *t);          // add token + checksum
bool     telem_verify(const telem_t *t);
int      periodic_init(periodic_t *p, unsigned first_ms, unsigned period_ms);
uint64_t periodic_wait(periodic_t *p);    // returns the NOMINAL release time of this activation

#endif