// name_open/MsgSend client, event subscription, JSON/UDP bridge to host (10.0.2.2:9000),
// forged-message injection (security test) and low-priority CPU stress threads.
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cerrno>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <sys/dispatch.h>
#include "common.hpp"

static int sock;
static sockaddr_in dst;
static uint32_t cseq;

static void *stress_thread(void *)
{
    set_rt_prio(5);                      // lower than every control thread
    for (;;) burn_us(5000);
    return nullptr;
}

static void pull_and_forward(int coid)
{
    req_t rq;
    rep_t rp;
    char js[256];

    std::memset(&rq, 0, sizeof rq);
    rq.type = MSG_GET_BATCH;
    rq.t.src = SRC_CLIENT;
    rq.t.seq = ++cseq;
    telem_seal(&rq.t);
    if (MsgSend(coid, &rq, sizeof rq, &rp, sizeof rp) == -1) { std::perror("[CLIENT] GET_BATCH"); return; }
    if (rp.status != 0 || rp.count > BATCH_MAX) return;
    for (uint32_t i = 0; i < rp.count; i++) {
        const telem_t *t = &rp.batch[i];
        int n = std::snprintf(js, sizeof js,
            "{\"src\":%u,\"seq\":%u,\"moisture\":%.1f,\"temp_c\":%.1f,\"npk\":%.2f,"
            "\"ts_ns\":%llu,\"irrigate\":%d}",
            t->src, t->seq, t->moisture, t->temp_c, t->npk,
            static_cast<unsigned long long>(t->ts_ns), t->moisture < MOIST_LOW ? 1 : 0);
        sendto(sock, js, n, 0, reinterpret_cast<sockaddr *>(&dst), sizeof dst);
    }
    if (rp.count) std::printf("[CLIENT] forwarded %u records to host\n", rp.count);
}

// Fault injection: forged telemetry (tampered after sealing) must be rejected by the broker
static void inject_forged(int coid)
{
    req_t rq;
    rep_t rp;

    std::memset(&rq, 0, sizeof rq);
    rq.type = MSG_TELEMETRY;
    rq.t.src = SRC_SENSOR;
    rq.t.seq = ++cseq;
    rq.t.moisture = 45.0;
    telem_seal(&rq.t);
    rq.t.moisture = 5.0;                 // tamper -> checksum mismatch
    if (MsgSend(coid, &rq, sizeof rq, &rp, sizeof rp) == -1) { std::perror("[FI] MsgSend"); return; }
    std::printf("[FI] forged telemetry %s\n", rp.status == EACCES ? "REJECTED (OK)" : "ACCEPTED (SECURITY FAIL)");
}

int main(int argc, char **argv)
{
    const char *host = "10.0.2.2";
    int port = 9000, stress = 0, coid = -1;
    bool inject = false;

    for (int i = 1; i < argc; i++) {
        if (!std::strcmp(argv[i], "--host") && i + 1 < argc) host = argv[++i];
        else if (!std::strcmp(argv[i], "--port") && i + 1 < argc) port = std::atoi(argv[++i]);
        else if (!std::strcmp(argv[i], "--inject")) inject = true;
        else if (!std::strcmp(argv[i], "--stress") && i + 1 < argc) stress = std::atoi(argv[++i]);
    }

    set_rt_prio(12);
    sock = socket(AF_INET, SOCK_DGRAM, 0);
    std::memset(&dst, 0, sizeof dst);
    dst.sin_family = AF_INET;
    dst.sin_port = htons(port);
    inet_pton(AF_INET, host, &dst.sin_addr);

    for (int i = 0; i < 15 && (coid = name_open(BROKER_NAME, 0)) < 0; i++) sleep(1);
    if (coid < 0) { std::fprintf(stderr, "[CLIENT] broker not found\n"); return 1; }

    for (int i = 0; i < stress; i++) { pthread_t t; pthread_create(&t, nullptr, stress_thread, nullptr); }

    periodic_t p;
    periodic_init(&p, 1000, 1000);       // 1 Hz batch pull; p.chid also receives broker alert events

    req_t rq;
    rep_t rp;
    std::memset(&rq, 0, sizeof rq);      // subscribe: broker will MsgDeliverEvent on anomalies
    rq.type = MSG_SUBSCRIBE;
    rq.t.src = SRC_CLIENT;
    rq.t.seq = ++cseq;
    telem_seal(&rq.t);
    SIGEV_PULSE_INIT(&rq.ev, p.coid, SIGEV_PULSE_PRIO_INHERIT, PULSE_ALERT, 0);
    if (MsgSend(coid, &rq, sizeof rq, &rp, sizeof rp) == -1 || rp.status != 0)
        std::fprintf(stderr, "[CLIENT] subscribe failed\n");
    else
        std::printf("[CLIENT] subscribed to alerts; forwarding to %s:%d\n", host, port);

    _pulse pu;
    for (;;) {
        int rcvid = MsgReceive(p.chid, &pu, sizeof pu, nullptr);
        if (rcvid != 0) continue;
        if (pu.code == PULSE_ALERT) std::printf("[CLIENT] ALERT event from broker\n");
        pull_and_forward(coid);
        if (inject && pu.code == PULSE_TIMER) inject_forged(coid);
    }
    return 0;
}