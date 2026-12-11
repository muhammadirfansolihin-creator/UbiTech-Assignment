#include "edge_shared.hpp"
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <sched.h>

void ring_push(const telem_t *s)
{
    uint32_t i;
    if (G.resolved) pthread_mutex_lock(&G.mtx);
    i = G.head;
    if (!G.resolved) sched_yield();
    G.ring[i % RING_SZ] = *s;
    G.head = i + 1;
    if (G.resolved) pthread_mutex_unlock(&G.mtx);
    __sync_fetch_and_add(&G.produced, 1);
}

static void make_sample(telem_t *s, uint16_t src, uint32_t seq, uint64_t release_ns, unsigned *seed)
{
    std::memset(s, 0, sizeof *s);
    s->src = src;
    s->seq = seq;
    s->ts_ns = release_ns;
    s->moisture = 40.0 + (rand_r(seed) % 100) / 10.0;   // 40..50 %
    s->temp_c   = 24.0 + (rand_r(seed) % 60) / 10.0;
    s->npk      = 0.5  + (rand_r(seed) % 30) / 100.0;
    if (seq % 5 == 0)   s->moisture = 20.0 + (rand_r(seed) % 80) / 10.0; // drought event every 500 ms
    if (seq % 37 == 36) s->moisture = 999.0;                             // injected sensor fault
}

void *sensor_thread(void *)
{
    periodic_t p;
    telem_t s;
    uint32_t seq = 0;
    unsigned seed = 1;
    double last_good = 45.0;

    set_rt_prio(PRIO_SENSOR);
    periodic_init(&p, 10, 100);                 // T = 100 ms, first release at epoch+10 ms
    while (G.run) {
        uint64_t release_ns = periodic_wait(&p);
        make_sample(&s, SRC_SENSOR, seq++, release_ns, &seed);

        // context-aware filter: reject physically impossible readings
        if (s.moisture < 0.0 || s.moisture > 100.0) s.moisture = last_good;
        else last_good = s.moisture;

        ring_push(&s);
        bool anomaly = (s.moisture < MOIST_LOW);

        pthread_mutex_lock(&G.mtx);
        G.latest = s;
        G.hb_sensor = now_ns();
        if (anomaly) {
            G.alarm = 1;
            G.alarm_sample = s;
            pthread_cond_signal(&G.cv);         // wake hard-RT actuator (M2)
        }
        pthread_mutex_unlock(&G.mtx);

        if (anomaly && G.broker_coid >= 0)      // async anomaly notification to M3
            MsgSendPulse(G.broker_coid, SIGEV_PULSE_PRIO_INHERIT, PULSE_ANOMALY, static_cast<int>(s.seq));
    }
    return nullptr;
}

void *lora_thread(void *)
{
    periodic_t p;
    telem_t s;
    uint32_t seq = 0;
    unsigned seed = 7;

    set_rt_prio(PRIO_SENSOR);
    periodic_init(&p, 10, 100);
    while (G.run) {
        uint64_t release_ns = periodic_wait(&p);
        make_sample(&s, SRC_LORA, seq++, release_ns, &seed);
        s.moisture = 45.0;                      // LoRa probe only feeds the buffer
        ring_push(&s);
    }
    return nullptr;
}

void *uplink_thread(void *)
{
    periodic_t p;
    req_t rq;
    rep_t rp;

    set_rt_prio(PRIO_UPLINK);
    periodic_init(&p, 300, 1000);
    while (G.run) {
        periodic_wait(&p);
        if (G.broker_coid < 0) continue;
        std::memset(&rq, 0, sizeof rq);
        pthread_mutex_lock(&G.mtx);
        rq.t = G.latest;
        pthread_mutex_unlock(&G.mtx);
        if (rq.t.src == 0) continue;
        rq.type = MSG_TELEMETRY;
        telem_seal(&rq.t);
        if (MsgSend(G.broker_coid, &rq, sizeof rq, &rp, sizeof rp) == -1)
            std::perror("[UPLINK] MsgSend");
        else if (rp.status != 0)
            std::fprintf(stderr, "[UPLINK] broker rejected telemetry (status %d)\n", rp.status);
    }
    return nullptr;
}