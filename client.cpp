// (Process 3)
// name_open/MsgSend client, event subscription, JSON/UDP bridge to host (10.0.2.2:9000),
// forged-message injection (security test) and low-priority CPU stress threads.
// Usage: ./client [--host 10.0.2.2] [--port 9000] [--inject] [--stress N]

#include "common.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <netinet/in.h>
#include <sstream>
#include <string>
#include <string_view>
#include <sys/dispatch.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

struct ClientConfig {
    std::string host = "10.0.2.2";
    uint16_t port = 9000;
    bool inject = false;
    int stress_threads = 0;
};

// RAII wrapper for POSIX socket descriptor
class UdpSocket {
public:
    UdpSocket() noexcept : fd_(socket(AF_INET, SOCK_DGRAM, 0)) {}
    ~UdpSocket() noexcept {
        if (fd_ >= 0) {
            close(fd_);
        }
    }

    [[nodiscard]] int fd() const noexcept { return fd_; }
    [[nodiscard]] bool valid() const noexcept { return fd_ >= 0; }

    UdpSocket(const UdpSocket&) = delete;
    UdpSocket& operator=(const UdpSocket&) = delete;

private:
    int fd_ = -1;
};

// RAII wrapper for QNX name_open connection ID
class BrokerConnection {
public:
    explicit BrokerConnection(int coid) noexcept : coid_(coid) {}
    ~BrokerConnection() noexcept {
        if (coid_ >= 0) {
            name_close(coid_);
        }
    }

    [[nodiscard]] int coid() const noexcept { return coid_; }
    [[nodiscard]] bool valid() const noexcept { return coid_ >= 0; }

    BrokerConnection(const BrokerConnection&) = delete;
    BrokerConnection& operator=(const BrokerConnection&) = delete;

private:
    int coid_ = -1;
};

void stress_worker() {
    set_rt_prio(5); // lower than every control thread
    while (true) {
        burn_us(5000);
    }
}

class ClientNode {
public:
    explicit ClientNode(ClientConfig cfg) : cfg_(std::move(cfg)) {}

    int run() {
        set_rt_prio(12);

        if (!sock_.valid()) {
            std::cerr << "[CLIENT] socket: " << std::strerror(errno) << '\n';
            return 1;
        }

        dst_.sin_family = AF_INET;
        dst_.sin_port = htons(cfg_.port);
        inet_pton(AF_INET, cfg_.host.c_str(), &dst_.sin_addr);

        int raw_coid = -1;
        for (int i = 0; i < 15 && (raw_coid = name_open(BROKER_NAME, 0)) < 0; ++i) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }

        BrokerConnection broker(raw_coid);
        if (!broker.valid()) {
            std::cerr << "[CLIENT] broker not found\n";
            return 1;
        }

        // Launch detached low-priority CPU stress workers
        for (int i = 0; i < cfg_.stress_threads; ++i) {
            std::thread(stress_worker).detach();
        }

        periodic_t p{};
        periodic_init(&p, 1000, 1000); // 1 Hz batch pull; p.chid also receives broker alert events

        subscribe(broker.coid(), p.coid);

        struct _pulse pu{};
        while (true) {
            const int rcvid = MsgReceive(p.chid, &pu, sizeof(pu), nullptr);
            if (rcvid != 0) {
                continue;
            }
            if (pu.code == PULSE_ALERT) {
                std::cout << "[CLIENT] ALERT event from broker\n";
            }
            pull_and_forward(broker.coid());
            if (cfg_.inject && pu.code == PULSE_TIMER) {
                inject_forged(broker.coid());
            }
        }
    }

private:
    void subscribe(int coid, int pulse_coid) {
        req_t rq{};
        rep_t rp{};

        rq.type = MSG_SUBSCRIBE;
        rq.t.src = SRC_CLIENT;
        rq.t.seq = ++cseq_;
        telem_seal(&rq.t);
        SIGEV_PULSE_INIT(&rq.ev, pulse_coid, SIGEV_PULSE_PRIO_INHERIT, PULSE_ALERT, 0);

        if (MsgSend(coid, &rq, sizeof(rq), &rp, sizeof(rp)) == -1 || rp.status != 0) {
            std::cerr << "[CLIENT] subscribe failed\n";
        } else {
            std::cout << "[CLIENT] subscribed to alerts; forwarding to "
                      << cfg_.host << ':' << cfg_.port << '\n';
        }
    }

    void pull_and_forward(int coid) {
        req_t rq{};
        rep_t rp{};

        rq.type = MSG_GET_BATCH;
        rq.t.src = SRC_CLIENT;
        rq.t.seq = ++cseq_;
        telem_seal(&rq.t);

        if (MsgSend(coid, &rq, sizeof(rq), &rp, sizeof(rp)) == -1) {
            std::cerr << "[CLIENT] GET_BATCH: " << std::strerror(errno) << '\n';
            return;
        }
        if (rp.status != 0 || rp.count > BATCH_MAX) {
            return;
        }

        for (uint32_t i = 0; i < rp.count; ++i) {
            const telem_t& t = rp.batch[i];
            const std::string json = format_telemetry_json(t);
            sendto(sock_.fd(),
                   json.data(),
                   json.size(),
                   0,
                   reinterpret_cast<const struct sockaddr*>(&dst_),
                   sizeof(dst_));
        }

        if (rp.count > 0) {
            std::cout << "[CLIENT] forwarded " << rp.count << " records to host\n";
        }
    }

    // Fault injection: forged telemetry (tampered after sealing) must be rejected by the broker
    void inject_forged(int coid) {
        req_t rq{};
        rep_t rp{};

        rq.type = MSG_TELEMETRY;
        rq.t.src = SRC_SENSOR;
        rq.t.seq = ++cseq_;
        rq.t.moisture = 45.0;
        telem_seal(&rq.t);
        rq.t.moisture = 5.0; // tamper -> checksum mismatch

        if (MsgSend(coid, &rq, sizeof(rq), &rp, sizeof(rp)) == -1) {
            std::cerr << "[FI] MsgSend: " << std::strerror(errno) << '\n';
            return;
        }

        std::cout << "[FI] forged telemetry "
                  << (rp.status == EACCES ? "REJECTED (OK)" : "ACCEPTED (SECURITY FAIL)")
                  << '\n';
    }

    static std::string format_telemetry_json(const telem_t& t) {
        std::ostringstream oss;
        oss << std::fixed
            << "{\"src\":" << t.src
            << ",\"seq\":" << t.seq
            << ",\"moisture\":" << std::setprecision(1) << t.moisture
            << ",\"temp_c\":" << std::setprecision(1) << t.temp_c
            << ",\"npk\":" << std::setprecision(2) << t.npk
            << ",\"ts_ns\":" << static_cast<unsigned long long>(t.ts_ns)
            << ",\"irrigate\":" << (t.moisture < MOIST_LOW ? 1 : 0) << '}';
        return oss.str();
    }

    ClientConfig cfg_;
    UdpSocket sock_;
    BrokerConnection* conn_ = nullptr;
    sockaddr_in dst_{};
    uint32_t cseq_ = 0;
};

ClientConfig parse_args(int argc, char** argv) {
    ClientConfig cfg;
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg{argv[i]};
        if (arg == "--host" && i + 1 < argc) {
            cfg.host = argv[++i];
        } else if (arg == "--port" && i + 1 < argc) {
            cfg.port = static_cast<uint16_t>(std::stoi(argv[++i]));
        } else if (arg == "--inject") {
            cfg.inject = true;
        } else if (arg == "--stress" && i + 1 < argc) {
            cfg.stress_threads = std::stoi(argv[++i]);
        }
    }
    return cfg;
}

} // namespace

int main(int argc, char** argv) {
    ClientNode client(parse_args(argc, argv));
    return client.run();
}