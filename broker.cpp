// name_attach + MsgReceive/MsgReply, pulses (anomaly), MsgDeliverEvent (alert to client),
// _PULSE_CODE_DISCONNECT handling, integrity + source allow-list + access policy.
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cstddef>
#include <cerrno>
#include <sys/neutrino.h>
#include <sys/iofunc.h>
#include <sys/dispatch.h>
#include "common.hpp"

union broker_msg_t { uint16_t type; _pulse pulse; req_t req; };   // not "msg_t": QNX already typedefs that

static const uint32_t QN = 256;
static telem_t  q[QN];
static uint32_t qh, qt;
static int      sub_rcvid = -1;
static sigevent sub_ev;
static uint32_t acc, rej, alerts;

static void notify_subscriber()
{
    if (sub_rcvid != -1 && MsgDeliverEvent(sub_rcvid, &sub_ev) == -1) {
        std::perror("[BROKER] MsgDeliverEvent");
        sub_rcvid = -1;                         // subscriber gone
    }
}

int main()
{
    set_rt_prio(35);
    name_attach_t *att = name_attach(nullptr, BROKER_NAME, 0);
    if (!att) { std::perror("name_attach"); return 1; }
    std::printf("[BROKER] up as /dev/name/local/%s\n", BROKER_NAME);

    broker_msg_t msg;
    rep_t rp;
    for (;;) {
        int rcvid = MsgReceive(att->chid, &msg, sizeof msg, nullptr);
        if (rcvid == -1) { if (errno == EINTR) continue; std::perror("MsgReceive"); break; }

        if (rcvid == 0) {                        // ---- pulses ----
            switch (msg.pulse.code) {
            case _PULSE_CODE_DISCONNECT:
                ConnectDetach(msg.pulse.scoid);  // client died/closed: release its connection
                break;
            case PULSE_ANOMALY:
                alerts++;
                notify_subscriber();             // async push to M4 client
                break;
            }
            continue;
        }
        if (msg.type == _IO_CONNECT) { MsgReply(rcvid, EOK, nullptr, 0); continue; }
        if (msg.type > _IO_BASE && msg.type <= _IO_MAX) { MsgError(rcvid, ENOSYS); continue; }

        std::memset(&rp, 0, sizeof rp);
        switch (msg.req.type) {

        case MSG_TELEMETRY: {
            const telem_t *t = &msg.req.t;
            bool src_ok = (t->src == SRC_SENSOR || t->src == SRC_LORA);
            if (!src_ok || !telem_verify(t)) {   // integrity + authentication
                rej++;
                rp.status = EACCES;
                std::fprintf(stderr, "[BROKER] REJECT telemetry src=%u seq=%u (bad token/checksum/source)  rej=%u\n",
                             t->src, t->seq, rej);
            } else {
                if (qh - qt == QN) qt++;         // drop oldest
                q[qh % QN] = *t; qh++; acc++;
                if (acc % 5 == 0)
                    std::printf("[BROKER] accepted=%u rejected=%u anomalies=%u\n", acc, rej, alerts);
            }
            MsgReply(rcvid, EOK, &rp, offsetof(rep_t, batch));
            break;
        }

        case MSG_SUBSCRIBE:                      // only the authenticated analytics client
            if (msg.req.t.src != SRC_CLIENT || !telem_verify(&msg.req.t)) {
                rp.status = EACCES; rej++;
            } else {
                sub_rcvid = rcvid;               // keep rcvid to MsgDeliverEvent later
                sub_ev = msg.req.ev;
            }
            MsgReply(rcvid, EOK, &rp, offsetof(rep_t, batch));
            break;

        case MSG_GET_BATCH: {
            uint32_t n = qh - qt;
            if (msg.req.t.src != SRC_CLIENT || !telem_verify(&msg.req.t)) {
                rp.status = EACCES; rej++; n = 0;
            }
            if (n > BATCH_MAX) n = BATCH_MAX;
            for (rp.count = 0; rp.count < n; rp.count++) rp.batch[rp.count] = q[qt++ % QN];
            MsgReply(rcvid, EOK, &rp, offsetof(rep_t, batch) + rp.count * sizeof(telem_t));
            break;
        }

        default:
            MsgError(rcvid, ENOSYS);
        }
    }
    name_detach(att, 0);
    return 0;
}