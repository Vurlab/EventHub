// Клієнт EventHub: команди зі stdin, кадри від сервера - у stdout. Режим --probes N - вимірювання RTT.
#include <atomic>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <mutex>
#include <sstream>
#include <thread>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include "common.h"

static int g_fd; static bool g_bench = false;
static std::mutex m; static std::condition_variable cv;
static long got_rid = 0; static std::string got_line;
static std::atomic<bool> g_stall{false}, g_quitting{false};

static void reader() {
    LineReader lr(4096); std::string line;
    for (;;) {
        while (g_stall) usleep(100000);          // імітація повільного одержувача
        int r = lr.next(g_fd, line, true);
        if (r != 1) {
            if (!g_quitting) { printf("<< EOF/ERR (r=%d): з'єднання з сервером втрачено\n", r); fflush(stdout); _exit(3); }
            return;
        }
        if (!g_bench) { printf("<< %s\n", line.c_str()); fflush(stdout); }
        if (line.compare(0, 4, "RES;") == 0) {
            auto f = split(line);
            std::lock_guard<std::mutex> l(m);
            got_rid = f.size() > 1 ? atol(f[1].c_str()) : 0; got_line = line; cv.notify_all();
        }
    }
}
// Один незавершений REQ: чекаємо RES з тим самим ID, скінченний тайм-аут 10 с.
static bool request(long rid, const std::string& frame, std::string& resp) {
    if (!send_line(g_fd, frame, true)) { printf("!! send failed\n"); return false; }
    std::unique_lock<std::mutex> l(m);
    if (!cv.wait_for(l, std::chrono::seconds(10), [&] { return got_rid == rid; })) {
        printf("!! TIMEOUT: результат запиту %ld невизначений\n", rid); fflush(stdout); return false;
    }
    resp = got_line; got_line.clear(); got_rid = -1;
    return true;
}

// Формує кадр з новим request_id і чекає на відповідь.
static bool call(long& rid, const std::string& id, const std::string& body, std::string& resp) {
    ++rid;
    return request(rid, "REQ;" + std::to_string(rid) + ";" + id + ";" + body, resp);
}

int main(int argc, char** argv) {
    int port = 50707, probes = 0, rcvbuf = 0; std::string id = "A";
    for (int i = 1; i + 1 < argc; ++i) {
        if (!strcmp(argv[i], "--port")) port = atoi(argv[i + 1]);
        else if (!strcmp(argv[i], "--id")) id = argv[i + 1];
        else if (!strcmp(argv[i], "--probes")) probes = atoi(argv[i + 1]);
        else if (!strcmp(argv[i], "--rcvbuf")) rcvbuf = atoi(argv[i + 1]);
    }
    g_bench = probes > 0;
    g_fd = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1; setsockopt(g_fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    if (rcvbuf) setsockopt(g_fd, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof rcvbuf);
    sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons(static_cast<uint16_t>(port));
    inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
    if (connect(g_fd, (sockaddr*)&a, sizeof a) == -1) { perror("connect"); return 1; }
    std::thread(reader).detach();

    long rid = 1; std::string resp;
    if (!request(rid, "REQ;1;" + id + ";HELLO", resp)) return 1;
    if (resp.find(";OK;") == std::string::npos) { if (g_bench) printf("HELLO failed: %s\n", resp.c_str()); return 1; }
    printf("INFO client=%s pid=%d\n", id.c_str(), getpid()); fflush(stdout);

    if (g_bench) {
        printf("READY\n"); fflush(stdout);
        std::string go; std::getline(std::cin, go);              // чекаємо "GO" від координатора тесту
        int S = 0, E = 0; double sum_ms = 0; long long t0 = mono_ns();
        for (int i = 1; i <= probes; ++i) {
            std::string tok = "t" + id + "_" + std::to_string(i);
            long long s = mono_ns();
            bool ok = call(rid, id, "PROBE;" + tok, resp) && resp.find(";OK;" + tok) != std::string::npos;
            if (ok) { S++; sum_ms += (mono_ns() - s) / 1e6; } else E++;
        }
        long long t1 = mono_ns();
        printf("BENCH id=%s S=%d E=%d start_ns=%lld end_ns=%lld sum_rtt_ms=%.3f\n", id.c_str(), S, E, t0, t1, sum_ms); fflush(stdout);
        std::getline(std::cin, go);                              // чекаємо, поки координатор зніме RSS сервера
        g_quitting = true; call(rid, id, "QUIT", resp);
        return 0;
    }
    std::string line;
    while (std::getline(std::cin, line)) {
        std::istringstream ss(line); std::vector<std::string> w; std::string t;
        while (ss >> t) w.push_back(t);
        if (w.empty()) continue;
        if (w[0] == "STALL") { g_stall = true; continue; }       // службова: клієнт перестає читати сокет
        std::string body = w[0];
        for (size_t i = 1; i < w.size(); ++i) body += ";" + w[i];
        if (w[0] == "QUIT") g_quitting = true;
        if (!call(rid, id, body, resp)) return 4;
        if (w[0] == "QUIT") return 0;
    }
    g_quitting = true; call(rid, id, "QUIT", resp);
    return 0;
}
