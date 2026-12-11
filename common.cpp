// common.cpp - timers (POSIX timer + QNX pulse), RT priority, integrity token
#include "common.hpp"
#include <cerrno>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <sched.h>

int      g_pin_cpu0 = 0;
uint64_t g_epoch_ns = 0;

static uint32_t fnv1a(const void *p, size_t n, uint32_t h)
{
    const uint8_t *b = static_cast<const uint8_t *>(p);
    while (n--) { h ^= *b++; h *= 16777619u; }
    return h;
}

uint64_t now_ns()
{
    timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ull + ts.tv_nsec;
}

// Wall-clock busy loop. If this thread is preempted it finishes as soon as it runs again,
// so a lock holder preempted by a medium-priority thread still stays blocked.
void burn_us(unsigned us)
{
    uint64_t end = now_ns() + static_cast<uint64_t>(us) * 1000ull;
    while (now_ns() < end) { }
}

int set_rt_prio(int prio)
{
    sched_param sp;
    if (g_pin_cpu0) {
        if (ThreadCtl(_NTO_TCTL_RUNMASK, reinterpret_cast<void *>(1)) == -1) {
            std::fprintf(stderr, "[PRIO] ThreadCtl(RUNMASK) failed: %s\n", std::strerror(errno));
        }
    }
    std::memset(&sp, 0, sizeof sp);
    sp.sched_priority = prio;
    int rc = pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);

    int actual_policy = 0;
    sched_param actual_sp{};
    pthread_getschedparam(pthread_self(), &actual_policy, &actual_sp);
    if (rc != 0 || actual_sp.sched_priority != prio) {
        std::fprintf(stderr, "[PRIO] wanted SCHED_FIFO/%d, got policy=%d prio=%d (rc=%d: %s)\n",
                     prio, actual_policy, actual_sp.sched_priority, rc, std::strerror(rc));
    }
    return rc;
}

void telem_seal(telem_t *t)
{
    uint32_t k = SECRET ^ (t->seq * 2654435761u) ^ t->src;
    t->pad = 0;
    t->token = fnv1a(&k, sizeof k, 2166136261u);
    t->checksum = fnv1a(t, offsetof(telem_t, checksum), 2166136261u);
}

bool telem_verify(const telem_t *t)
{
    telem_t c = *t;
    telem_seal(&c);
    return c.token == t->token && c.checksum == t->checksum;
}

// Periodic activation = POSIX timer on CLOCK_MONOTONIC delivering a QNX pulse to a private channel.
// First expiry is ABSOLUTE (common epoch + offset) so all threads keep the same phase.
int periodic_init(periodic_t *p, unsigned first_ms, unsigned period_ms)
{
    sigevent ev;
    itimerspec it;
    sched_param sp;
    int policy = 0;

    p->chid = ChannelCreate(0);
    if (p->chid < 0) return -1;
    p->coid = ConnectAttach(0, 0, p->chid, _NTO_SIDE_CHANNEL, 0);
    if (p->coid < 0) return -1;

    // Stamp the timer pulse with the calling thread's own SCHED_FIFO priority
    // instead of SIGEV_PULSE_PRIO_INHERIT (which inherits the priority of whatever
    // low-priority thread happened to be on the CPU when the timer fired).
    pthread_getschedparam(pthread_self(), &policy, &sp);
    SIGEV_PULSE_INIT(&ev, p->coid, sp.sched_priority, PULSE_TIMER, 0);
    if (timer_create(CLOCK_MONOTONIC, &ev, &p->tid) == -1) return -1;

    uint64_t first = (g_epoch_ns ? g_epoch_ns : now_ns()) + static_cast<uint64_t>(first_ms) * 1000000ull;
    p->next_ns   = first;
    p->period_ns = static_cast<uint64_t>(period_ms) * 1000000ull;

    std::memset(&it, 0, sizeof it);
    it.it_value.tv_sec     = first / 1000000000ull;
    it.it_value.tv_nsec    = first % 1000000000ull;
    it.it_interval.tv_sec  = period_ms / 1000;
    it.it_interval.tv_nsec = (period_ms % 1000) * 1000000L;
    return timer_settime(p->tid, TIMER_ABSTIME, &it, nullptr);
}

uint64_t periodic_wait(periodic_t *p)
{
    _pulse pu;
    MsgReceive(p->chid, &pu, sizeof pu, nullptr);
    uint64_t nominal_ns = p->next_ns;
    p->next_ns += p->period_ns;
    return nominal_ns;
}