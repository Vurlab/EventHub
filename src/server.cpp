// Broker (сервер EventHub): TCP loopback для клієнтів, два анонімні канали до Archive.
#include <atomic>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <map>
#include <memory>
#include <mutex>
#include <regex>
#include <set>
#include <thread>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <sys/wait.h>
#include "common.h"

static const size_t MAX_REQ = 512, MAX_EVENTS = 1000, MAX_CLIENTS = 20;
static const int HELPER_TIMEOUT_MS = 10000, SEND_TIMEOUT_S = 1;
static std::atomic<bool> g_stop{false};

// ---------- журнал ----------
static FILE* g_jf; static std::mutex g_jm;
static void jlog(const std::string& cid, const std::string& ev, const std::string& op, std::string res) {
    for (auto& ch : res) if (ch == ',') ch = '|';   // кома - роздільник CSV
    std::lock_guard<std::mutex> l(g_jm);
    fprintf(g_jf, "%s,%d,broker,%s,%s,%s,%s\n", ts().c_str(), getpid(), cid.c_str(), ev.c_str(), op.c_str(), res.c_str());
    fflush(g_jf);
}

// ---------- помічник Archive: два анонімні канали ----------
static int g_cmd_w = -1, g_rep_r = -1; static pid_t g_helper = -1;
static std::atomic<bool> g_helper_ok{false}; static std::mutex g_helper_m;

static bool start_helper(const char* path, const char* out) {
    int cmd[2], rep[2];
    if (pipe2(cmd, O_CLOEXEC) == -1 || pipe2(rep, O_CLOEXEC) == -1) { perror("pipe2"); return false; }
    pid_t p = fork();
    if (p < 0) { perror("fork"); return false; }
    if (p == 0) {  // нащадок: stdin <- cmd[0], stdout -> rep[1]; dup2 знімає FD_CLOEXEC
        if (dup2(cmd[0], STDIN_FILENO) == -1 || dup2(rep[1], STDOUT_FILENO) == -1) _exit(126);
        execl(path, path, "--out", out, (char*)nullptr);
        _exit(127);
    }
    close(cmd[0]); close(rep[1]);        // батько залишає cmd[1] (запис) і rep[0] (читання)
    g_cmd_w = cmd[1]; g_rep_r = rep[0]; g_helper = p;
    return true;
}
static LineReader g_hr(512);
// Один обмін із помічником; false - HELPER_ERROR (EOF, помилка API або тайм-аут).
static bool helper_call(const std::string& req, std::string& rep) {
    std::lock_guard<std::mutex> l(g_helper_m);
    if (!g_helper_ok) return false;
    if (!send_line(g_cmd_w, req, false)) { g_helper_ok = false; jlog("-", "HELPER", "WRITE", "FAIL"); return false; }
    int r = g_hr.next(g_rep_r, rep, false, HELPER_TIMEOUT_MS);
    if (r != 1) {
        g_helper_ok = false;
        jlog("-", "HELPER", "READ", r == 0 ? "EOF" : r == -3 ? "TIMEOUT" : "ERROR");
        return false;
    }
    return true;
}

// ---------- стан ----------
struct Client {
    int fd; std::mutex wm; std::string id; bool bound = false; long last_rid = 0;
    std::set<std::string> subs;   // захищається g_sm
};
using CP = std::shared_ptr<Client>;
static std::mutex g_sm;            // короткі операції над станом, без I/O
static std::map<std::string, CP> g_by_id;
static std::set<CP> g_all;
static std::set<std::string> g_events;
static std::map<std::string, int> g_stats{{"TEMP", 0}, {"BUILD", 0}};
static std::mutex g_pubm;          // серіалізує обмін з Archive при PUB
static std::atomic<int> g_active{0};

static bool push(const CP& c, const std::string& line, const std::string& what) {
    std::lock_guard<std::mutex> l(c->wm);          // один писач на сокет одночасно
    if (send_line(c->fd, line, true)) return true;
    jlog(c->id, what, "SEND", "SLOW_DISCONNECT");  // повільний/мертвий одержувач
    shutdown(c->fd, SHUT_RDWR);
    return false;
}
static std::string res(long rid, const std::string& tail) { return "RES;" + std::to_string(rid) + ";" + tail; }
static std::string err(long rid, const char* code) { return res(rid, std::string("ERR;") + code); }

static long cpu_us() { timespec t; clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &t); return t.tv_sec * 1000000L + t.tv_nsec / 1000; }
static long rss_kb() {
    FILE* f = fopen("/proc/self/status", "r"); char l[256]; long v = -1;
    while (f && fgets(l, sizeof l, f)) if (!strncmp(l, "VmRSS:", 6)) { v = atol(l + 6); break; }
    if (f) fclose(f);
    return v;
}
static bool valid_topic(const std::string& t) { return t == "TEMP" || t == "BUILD"; }

static void handle(CP c) {
    static const std::regex re_cid("^(A|B|C|L([1-9]|10))$"), re_eid("^[A-Za-z0-9_]{1,16}$"), re_tok("^[A-Za-z0-9_-]{1,32}$");
    LineReader lr(MAX_REQ);
    std::string line, reason = "EOF";
    for (;;) {
        int r = lr.next(c->fd, line, true);
        if (r == -2) { push(c, err(0, "BAD_REQUEST"), "ERR"); reason = "TOO_LONG"; break; }
        if (r != 1) { reason = r == 0 ? "EOF" : "RECV_ERROR"; break; }
        auto f = split(line);
        long rid = 0;
        if (f.size() >= 4 && f[0] == "REQ" && !f[1].empty() && f[1].find_first_not_of("0123456789") == std::string::npos && f[1].size() < 10)
            rid = atol(f[1].c_str());
        if (rid <= 0 || rid <= c->last_rid) { jlog(c->id, "-", "?", "BAD_REQUEST"); push(c, err(rid > 0 ? rid : 0, "BAD_REQUEST"), "ERR"); continue; }
        c->last_rid = rid;
        const std::string& cid = f[2]; const std::string& op = f[3];
        std::vector<std::string> a(f.begin() + 4, f.end());
        std::string out; bool quit = false;
        auto done = [&](const std::string& result) { jlog(c->bound ? c->id : cid, "REQ" + std::to_string(rid), op, result); };

        if (op == "HELLO") {
            if (!a.empty() || !std::regex_match(cid, re_cid)) out = err(rid, "BAD_REQUEST");
            else if (c->bound) out = err(rid, "BAD_STATE");
            else {
                std::lock_guard<std::mutex> l(g_sm);
                if (g_by_id.count(cid)) out = err(rid, "DUPLICATE");
                else { g_by_id[cid] = c; c->id = cid; c->bound = true; out = res(rid, "OK;" + std::to_string(getpid())); }
            }
        } else if (!c->bound) out = err(rid, "BAD_STATE");
        else if (cid != c->id) out = err(rid, "BAD_REQUEST");
        else if (op == "PROBE") {
            std::string rep;
            if (a.size() != 1 || !std::regex_match(a[0], re_tok)) out = err(rid, "BAD_REQUEST");
            else if (!helper_call("PROBE;" + a[0], rep)) out = err(rid, "HELPER_ERROR");
            else if (rep != "ACK;" + a[0]) out = err(rid, "HELPER_ERROR");
            else out = res(rid, "OK;" + a[0]);
        } else if (op == "SUB" || op == "UNSUB") {
            if (a.size() != 1 || !valid_topic(a[0])) out = err(rid, "BAD_REQUEST");
            else {
                std::lock_guard<std::mutex> l(g_sm);
                if (op == "SUB") out = res(rid, c->subs.insert(a[0]).second ? "OK;SUBSCRIBED" : "OK;ALREADY");
                else out = c->subs.erase(a[0]) ? res(rid, "OK;UNSUBSCRIBED") : err(rid, "NOT_FOUND");
            }
        } else if (op == "PUB") {
            if (a.size() != 3 || !std::regex_match(a[0], re_eid) || !valid_topic(a[1]) || a[2].empty() || a[2].size() > 64) out = err(rid, "BAD_REQUEST");
            else {
                std::vector<CP> targets; bool ok = false;
                {
                    std::lock_guard<std::mutex> pl(g_pubm);   // обмін з Archive по одному
                    { std::lock_guard<std::mutex> l(g_sm);
                      if (g_events.count(a[0])) out = err(rid, "DUPLICATE");
                      else if (g_events.size() >= MAX_EVENTS) out = err(rid, "BUSY"); }
                    if (out.empty()) {
                        std::string rep;
                        if (!helper_call("PUB;" + a[0] + ";" + a[1] + ";" + a[2], rep) || rep != "ACK;" + a[0]) out = err(rid, "HELPER_ERROR");
                        else {   // ACK отримано: фіксуємо стан і збираємо підписників
                            std::lock_guard<std::mutex> l(g_sm);
                            g_events.insert(a[0]); g_stats[a[1]]++;
                            for (auto& x : g_all) if (x->subs.count(a[1])) targets.push_back(x);
                            out = res(rid, "OK;ACCEPTED"); ok = true;
                        }
                    }
                }
                done(out.substr(out.find(';', 4) + 1));
                push(c, out, "RES");
                if (ok) for (auto& t : targets) {   // розсилка поза mutex стану
                    bool d = push(t, "EVT;EVENT;" + a[0] + ";" + a[1] + ";" + a[2], "EVT" + a[0]);
                    jlog(t->id, "EVT:" + a[0], "DELIVER", d ? "OK" : "FAIL");
                }
                continue;
            }
        } else if (op == "STATS") {
            if (!a.empty()) out = err(rid, "BAD_REQUEST");
            else {
                std::lock_guard<std::mutex> l(g_sm);
                std::string st, sb;
                for (auto& kv : g_stats) st += (st.empty() ? "" : ",") + kv.first + "=" + std::to_string(kv.second);
                for (auto& x : g_all) for (auto& t : x->subs) if (x->bound) sb += (sb.empty() ? "" : ",") + x->id + ":" + t;
                out = res(rid, "OK;" + st + ";" + (sb.empty() ? "-" : sb));
            }
        } else if (op == "DIAG") {
            out = res(rid, "OK;" + std::to_string(getpid()) + ";" + std::to_string(g_helper) + ";" + std::to_string(cpu_us()) + ";" + std::to_string(rss_kb()));
        } else if (op == "QUIT") { out = res(rid, "OK;BYE"); quit = true; }
        else out = err(rid, "UNKNOWN_OP");

        done(out.substr(out.find(';', 4) + 1));
        push(c, out, "RES");
        if (quit) { reason = "QUIT"; break; }
    }
    // очищення: усі підписки й ім'я клієнта звільняються
    { std::lock_guard<std::mutex> l(g_sm); if (c->bound) g_by_id.erase(c->id); g_all.erase(c); c->subs.clear(); }
    jlog(c->bound ? c->id : "-", "-", "DISCONNECT", reason);
    close(c->fd);
    g_active--;
}

static void on_sig(int) { g_stop = true; }

int main(int argc, char** argv) {
    int port = 50707; const char* archive = "./archive"; const char* out = "events.csv"; const char* jpath = "journal.csv";
    for (int i = 1; i + 1 < argc; ++i) {
        if (!strcmp(argv[i], "--port")) port = atoi(argv[i + 1]);
        else if (!strcmp(argv[i], "--archive")) archive = argv[i + 1];
        else if (!strcmp(argv[i], "--out")) out = argv[i + 1];
        else if (!strcmp(argv[i], "--journal")) jpath = argv[i + 1];
    }
    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa{}; sa.sa_handler = on_sig; sigaction(SIGINT, &sa, nullptr); sigaction(SIGTERM, &sa, nullptr);
    g_jf = fopen(jpath, "we");   // "e" = O_CLOEXEC: Archive не успадковує журнал сервера
    if (!g_jf) { perror("journal"); return 1; }
    fprintf(g_jf, "time,pid,role,client_id,request_or_event,operation,result\n");

    if (!start_helper(archive, out)) return 1;
    g_helper_ok = true;
    std::string rep;
    if (!helper_call("PROBE;init", rep) || rep != "ACK;init") { fprintf(stderr, "broker: Archive не відповідає\n"); return 1; }

    int ls = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    int one = 1; setsockopt(ls, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_port = htons(static_cast<uint16_t>(port));
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);   // тільки loopback
    if (ls < 0 || bind(ls, (sockaddr*)&addr, sizeof addr) == -1 || listen(ls, 16) == -1) { perror("bind/listen"); return 1; }
    printf("broker pid=%d port=%d archive_pid=%d\n", getpid(), port, g_helper); fflush(stdout);
    jlog("-", "-", "START", "pid=" + std::to_string(getpid()) + " archive=" + std::to_string(g_helper));

    while (!g_stop) {
        pollfd pf{ls, POLLIN, 0};
        if (poll(&pf, 1, 200) <= 0) continue;
        int fd = accept4(ls, nullptr, nullptr, SOCK_CLOEXEC);
        if (fd < 0) continue;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
        timeval tv{SEND_TIMEOUT_S, 0}; setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
        int sb = 8192; setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sb, sizeof sb);
        auto c = std::make_shared<Client>(); c->fd = fd;
        bool full;
        { std::lock_guard<std::mutex> l(g_sm); full = g_all.size() >= MAX_CLIENTS; if (!full) g_all.insert(c); }
        if (full) { send_line(fd, "RES;0;ERR;BUSY", true); close(fd); continue; }
        g_active++;
        std::thread(handle, c).detach();
    }
    // контрольоване завершення
    jlog("-", "-", "STOP", "signal");
    close(ls);
    { std::lock_guard<std::mutex> l(g_sm); for (auto& x : g_all) shutdown(x->fd, SHUT_RDWR); }
    for (int i = 0; i < 30 && g_active > 0; ++i) usleep(100000);
    if (g_helper_ok) send_line(g_cmd_w, "END", false);
    close(g_cmd_w); close(g_rep_r);
    int st = 0; waitpid(g_helper, &st, 0);
    jlog("-", "-", "HELPER_EXIT", WIFEXITED(st) ? "code=" + std::to_string(WEXITSTATUS(st)) : "signal=" + std::to_string(WTERMSIG(st)));
    fclose(g_jf);
    return 0;
}
