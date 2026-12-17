#include <fcntl.h>
// Тестовий координатор EventHub (T1-T8). Сервер і клієнти запускаються як окремі процеси.
#include <algorithm>
#include <arpa/inet.h>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <poll.h>
#include <set>
#include <sstream>
#include <string>
#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>
namespace fs = std::filesystem;
using std::string;
using Strings = std::vector<string>;

static string BASE, OUT;
static std::ofstream LOGF;
static int g_port = 51000, g_fail = 0;

static void logs(const string& s) { printf("%s\n", s.c_str()); fflush(stdout); LOGF << s << std::endl; }
static void check(const string& name, bool ok, const string& detail = "") {
    if (!ok) g_fail++;
    logs((ok ? "  [OK]   " : "  [FAIL] ") + name + (detail.empty() ? "" : "  (" + detail + ")"));
}
static double now() { return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count(); }
static void pause_ms(int ms) { std::this_thread::sleep_for(std::chrono::milliseconds(ms)); }
static bool has(const string& s, const string& part) { return s.find(part) != string::npos; }
static bool ends(const string& s, const string& t) { return s.size() >= t.size() && s.compare(s.size() - t.size(), t.size(), t) == 0; }
static Strings split(const string& s, char d) {
    Strings v; std::stringstream ss(s); string x;
    while (std::getline(ss, x, d)) v.push_back(x);
    return v;
}
static string join(const Strings& v) { string r; for (auto& x : v) r += (r.empty() ? "" : " | ") + x; return r; }

// Дочірній процес із каналами на stdin/stdout.
struct Proc {
    pid_t pid = -1; int in = -1, out = -1; bool done = false; string buf;
    Proc(const Strings& args, const string& cwd = "", const string& errfile = "") {
        int a[2], b[2];
        if (pipe2(a, O_CLOEXEC) || pipe2(b, O_CLOEXEC)) { perror("pipe2"); exit(1); }
        pid = fork();
        if (pid < 0) { perror("fork"); exit(1); }
        if (pid == 0) {
            if (!cwd.empty() && chdir(cwd.c_str())) _exit(126);
            dup2(a[0], 0); dup2(b[1], 1);
            if (!errfile.empty()) { int e = open(errfile.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644); dup2(e, 2); }
            std::vector<char*> av;
            for (auto& s : args) av.push_back(const_cast<char*>(s.c_str()));
            av.push_back(nullptr);
            execv(av[0], av.data());
            _exit(127);
        }
        close(a[0]); close(b[1]); in = a[1]; out = b[0];
    }
    void send(const string& line) {
        string s = line + "\n"; size_t off = 0;
        while (off < s.size()) { ssize_t n = write(in, s.data() + off, s.size() - off); if (n <= 0) return; off += n; }
    }
    // 1 - рядок прочитано, 0 - тайм-аут, -1 - кінець потоку
    int line(string& l, double deadline) {
        for (;;) {
            size_t p = buf.find('\n');
            if (p != string::npos) { l = buf.substr(0, p); buf.erase(0, p + 1); return 1; }
            double left = deadline - now();
            if (left <= 0) return 0;
            pollfd f{out, POLLIN, 0};
            if (poll(&f, 1, int(left * 1000) + 1) <= 0) continue;
            char tmp[4096]; ssize_t n = read(out, tmp, sizeof tmp);
            if (n <= 0) return -1;
            buf.append(tmp, n);
        }
    }
    bool wait_exit(double t) {
        double end = now() + t;
        while (!done) {
            if (waitpid(pid, nullptr, WNOHANG) == pid) done = true;
            else if (now() > end) return false;
            else pause_ms(5);
        }
        return true;
    }
    void kill_wait() { if (!done) { kill(pid, SIGKILL); waitpid(pid, nullptr, 0); done = true; } }
    ~Proc() { close(in); close(out); kill_wait(); }
};

struct Server {
    string dir; int port; pid_t pid = 0, helper = 0; std::unique_ptr<Proc> p;
    Server(const string& name) : dir(OUT + "/" + name), port(++g_port) {
        fs::create_directories(dir);
        p = std::make_unique<Proc>(Strings{BASE + "/server", "--port", std::to_string(port), "--archive", BASE + "/archive",
                                           "--out", "events.csv", "--journal", "journal.csv"}, dir, dir + "/stderr.txt");
        string l;
        if (p->line(l, now() + 5) != 1) { logs("Сервер не запустився, див. " + dir + "/stderr.txt"); exit(1); }
        for (auto& x : split(l, ' ')) {
            if (x.rfind("pid=", 0) == 0) pid = std::stoi(x.substr(4));
            if (x.rfind("archive_pid=", 0) == 0) helper = std::stoi(x.substr(12));
        }
    }
    void stop() { kill(p->pid, SIGTERM); p->wait_exit(10); }
};

struct Client {
    string id; Proc p; Strings lines, evts, res;
    Client(const Server& s, const string& cid, const Strings& extra = {})
        : id(cid), p(args(s, cid, extra)) {
        wait([&] { for (auto& l : lines) if (l.rfind("INFO", 0) == 0) return true; return false; }, 5);
    }
    static Strings args(const Server& s, const string& cid, const Strings& extra) {
        Strings a{BASE + "/client", "--port", std::to_string(s.port), "--id", cid};
        a.insert(a.end(), extra.begin(), extra.end());
        return a;
    }
    template <class F> bool wait(F pred, double t) {
        double end = now() + t; string l;
        while (!pred()) {
            if (p.line(l, end) != 1) return false;
            lines.push_back(l);
            if (l.rfind("<< RES;", 0) == 0) res.push_back(l.substr(3));
            if (l.rfind("<< EVT;", 0) == 0) evts.push_back(l.substr(3));
        }
        return true;
    }
    string cmd(const string& c, double t = 12) {
        size_t n = res.size(); p.send(c);
        return wait([&] { return res.size() > n; }, t) ? res[n] : "";
    }
    bool wait_evts(size_t n, double t = 5) { return wait([&] { return evts.size() >= n; }, t); }
    // дочитати події, які вже надійшли
    void drain(double t = 0.3) { wait([] { return false; }, t); }
    void quit() { cmd("QUIT", 3); if (!p.wait_exit(3)) p.kill_wait(); }
};

using Row = std::map<string, string>;
static std::vector<Row> csv(const string& path) {
    std::ifstream f(path); std::vector<Row> rows; string l;
    if (!std::getline(f, l)) return rows;
    Strings h = split(l, ',');
    while (std::getline(f, l)) {
        Strings v = split(l, ','); Row r;
        for (size_t i = 0; i < h.size() && i < v.size(); i++) r[h[i]] = v[i];
        rows.push_back(r);
    }
    return rows;
}

static void t1() {
    logs("== T1. IPC: A, B, C одночасно, PROBE через сервер і Archive");
    Server s("T1"); Client A(s, "A"), B(s, "B"), C(s, "C");
    for (Client* c : {&A, &B, &C}) {
        string r = c->cmd("PROBE tok_" + c->id + "1");
        check("PROBE від " + c->id, ends(r, "OK;tok_" + c->id + "1"), r);
    }
    Strings d = split(A.cmd("DIAG"), ';');
    std::set<pid_t> pids{s.pid, s.helper, A.p.pid, B.p.pid, C.p.pid};
    string list;
    for (pid_t x : pids) list += (list.empty() ? "" : ",") + std::to_string(x);
    fflush(stdout);
    if (FILE* ps = popen(("ps -o pid,ppid,etimes,rss,args -p " + list).c_str(), "r")) {
        char b[512]; while (fgets(b, sizeof b, ps)) { string l = b; if (ends(l, "\n")) l.pop_back(); logs(l); }
        pclose(ps);
    }
    check("5 різних PID одночасно", pids.size() == 5, list);
    check("DIAG збігається з PID сервера й Archive", d.size() > 4 && std::stoi(d[3]) == s.pid && std::stoi(d[4]) == s.helper);
    A.quit(); B.quit(); C.quit(); s.stop();
}

static void t2() {
    logs("== T2. Контрольний сценарій варіанта 1");
    Server s("T2"); Client A(s, "A"), B(s, "B"), C(s, "C");
    auto run = [](Client& c, const string& l) { string r = c.cmd(l); logs("    " + c.id + ": " + l + "  ->  " + r); return r; };
    run(A, "SUB TEMP"); run(B, "SUB BUILD");
    run(C, "PUB E1 TEMP 21"); run(C, "PUB E2 BUILD OK"); run(C, "PUB E3 TEMP 23");
    A.wait_evts(2); check("A отримав E1,E3 без POLL", A.evts == Strings{"EVT;EVENT;E1;TEMP;21", "EVT;EVENT;E3;TEMP;23"}, join(A.evts));
    B.wait_evts(1); check("B отримав E2", B.evts == Strings{"EVT;EVENT;E2;BUILD;OK"}, join(B.evts));
    run(A, "UNSUB TEMP"); run(C, "PUB E4 TEMP 25"); A.drain(0.4);
    check("A не отримав E4", A.evts.size() == 2, join(A.evts));
    string r = run(C, "PUB E2 BUILD OK"); check("повтор E2 -> ERR DUPLICATE", ends(r, "ERR;DUPLICATE"), r);
    r = run(C, "STATS"); check("STATS TEMP=3, BUILD=1", has(r, "BUILD=1,TEMP=3"), r);
    A.quit(); B.quit(); C.quit(); s.stop();
    Strings ids, dl;
    for (auto& x : csv(s.dir + "/events.csv")) ids.push_back(x["event_id"]);
    check("events.csv: E1,E2,E3,E4 по одному разу", ids == Strings{"E1", "E2", "E3", "E4"}, join(ids));
    for (auto& x : csv(s.dir + "/journal.csv")) if (x["operation"] == "DELIVER") dl.push_back(x["client_id"] + " " + x["request_or_event"]);
    std::sort(dl.begin(), dl.end());
    check("журнал доставки: A-E1, A-E3, B-E2", dl == Strings{"A EVT:E1", "A EVT:E3", "B EVT:E2"}, join(dl));
}

static void t3() {
    logs("== T3. Конкурентність: A і B публікують одночасно, C запитує стан");
    Server s("T3"); Client A(s, "A"), B(s, "B"), C(s, "C");
    C.cmd("SUB TEMP"); C.cmd("SUB BUILD");
    Strings ra, rb, rc; string da, db;
    auto pub = [](Client& c, const string& pref, const string& topic, Strings& out, string& dup) {
        for (int i = 1; i <= 10; i++) out.push_back(c.cmd("PUB " + pref + std::to_string(i) + " " + topic + " " + std::to_string(i)));
        dup = c.cmd("PUB DUP1 TEMP 1");
    };
    std::thread a([&] { pub(A, "X", "TEMP", ra, da); }), b([&] { pub(B, "Y", "BUILD", rb, db); });
    std::thread c([&] { for (int i = 1; i <= 15; i++) rc.push_back(C.cmd("PROBE c" + std::to_string(i))); });
    a.join(); b.join(); c.join();
    check("гонка за один ID: рівно один OK, інший DUPLICATE",
          (ends(da, "OK;ACCEPTED") && ends(db, "ERR;DUPLICATE")) || (ends(db, "OK;ACCEPTED") && ends(da, "ERR;DUPLICATE")), da + " | " + db);
    bool all = true; for (auto* v : {&ra, &rb}) for (auto& r : *v) all = all && ends(r, "OK;ACCEPTED");
    check("усі 20 публікацій прийняті", all);
    bool pr = true; for (auto& r : rc) pr = pr && has(r, ";OK;c");
    check("усі PROBE від C успішні під час гонки", pr);
    string st = C.cmd("STATS"); check("STATS узгоджений: TEMP=11, BUILD=10", has(st, "BUILD=10,TEMP=11"), st);
    check("C отримав усі 21 подію", C.wait_evts(21, 6), std::to_string(C.evts.size()));
    Strings x, y, wx, wy;
    for (auto& e : C.evts) { Strings f = split(e, ';'); if (f[2][0] == 'X') x.push_back(f[2]); if (f[2][0] == 'Y') y.push_back(f[2]); }
    for (int i = 1; i <= 10; i++) { wx.push_back("X" + std::to_string(i)); wy.push_back("Y" + std::to_string(i)); }
    check("порядок подій кожного видавця збережено", x == wx && y == wy);
    A.quit(); B.quit(); C.quit(); s.stop();
    auto rows = csv(s.dir + "/events.csv"); std::set<string> u;
    for (auto& r : rows) u.insert(r["event_id"]);
    check("events.csv: 21 унікальний запис", rows.size() == 21 && u.size() == 21, std::to_string(rows.size()));
}

static string raw(int port, const Strings& chunks) {
    int so = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    sockaddr_in ad{}; ad.sin_family = AF_INET; ad.sin_port = htons(port); inet_pton(AF_INET, "127.0.0.1", &ad.sin_addr);
    if (connect(so, (sockaddr*)&ad, sizeof ad)) { close(so); return "connect failed"; }
    for (auto& c : chunks) { send(so, c.data(), c.size(), MSG_NOSIGNAL); pause_ms(150); }
    pause_ms(500);
    string got;
    for (;;) {
        pollfd f{so, POLLIN, 0};
        if (poll(&f, 1, 2000) <= 0) break;
        char b[4096]; ssize_t n = recv(so, b, sizeof b, 0);
        if (n <= 0) { got += "<EOF>"; break; }
        got.append(b, n);
    }
    close(so);
    std::replace(got.begin(), got.end(), '\n', ' ');
    return got;
}

static void t4() {
    logs("== T4. Валідація");
    Server s("T4"); Client A(s, "A"), B(s, "B"), C(s, "C");
    auto exp = [](Client& c, const string& l, const string& e) { string r = c.cmd(l); check(c.id + ": " + l + " -> " + e, ends(r, e), r); };
    exp(A, "FOO bar", "ERR;UNKNOWN_OP");
    exp(A, "SUB HUMIDITY", "ERR;BAD_REQUEST");
    exp(A, "PUB E1 TEMP", "ERR;BAD_REQUEST");
    exp(A, "PUB E1 TEMP 20", "OK;ACCEPTED");
    exp(B, "PUB E1 TEMP 99", "ERR;DUPLICATE");
    exp(A, "UNSUB BUILD", "ERR;NOT_FOUND");
    exp(A, "SUB TEMP", "OK;SUBSCRIBED");
    exp(A, "SUB TEMP", "OK;ALREADY");
    { Client D(s, "A"); D.drain(1); check("повторний ID A відхилено (DUPLICATE)", has(join(D.lines), "ERR;DUPLICATE"), join(D.lines)); }
    string g = raw(s.port, {"garbage\n"}); check("сміттєвий кадр -> BAD_REQUEST", has(g, "ERR;BAD_REQUEST"), g);
    g = raw(s.port, {"REQ;1;L1;HELLO\n", "REQ;2;L1;PROBE;" + string(600, 'x') + "\n"});
    check("надмірний кадр -> BAD_REQUEST і розрив", has(g, "ERR;BAD_REQUEST") && has(g, "<EOF>"), g.substr(0, 80));
    g = raw(s.port, {"REQ;1;L2;HE", "LLO\nREQ;2;L2;PRO", "BE;zz\n"});
    check("фрагментований кадр зібрано правильно", has(g, "RES;1;OK;") && has(g, "RES;2;OK;zz"), g);
    g = raw(s.port, {"REQ;1;L3;PROBE;t\n"}); check("запит до HELLO -> BAD_STATE", has(g, "ERR;BAD_STATE"), g);
    exp(C, "PROBE alive", "OK;alive");
    exp(A, "STATS", "OK;BUILD=0,TEMP=1;A:TEMP");
    A.quit(); B.quit(); C.quit(); s.stop();
}

static void t5() {
    logs("== T5. Розрив: клієнт B закрито без QUIT");
    Server s("T5"); Client A(s, "A"), B(s, "B"), C(s, "C");
    B.cmd("SUB TEMP"); A.cmd("SUB TEMP");
    logs("    до розриву: " + A.cmd("STATS"));
    B.p.kill_wait(); pause_ms(300);
    string st = A.cmd("STATS"); check("B зник зі списку підписок", has(st, ";A:TEMP") && !has(st, "B:TEMP"), st);
    int n = 0;
    for (auto& x : csv(s.dir + "/journal.csv")) if (x["operation"] == "DISCONNECT" && x["client_id"] == "B" && x["result"] == "EOF") n++;
    check("журнал: DISCONNECT B (EOF)", n == 1);
    string r = C.cmd("PUB E1 TEMP 5"); check("C публікує, сервер працює", ends(r, "OK;ACCEPTED"), r);
    A.wait_evts(1); check("A отримав подію", A.evts == Strings{"EVT;EVENT;E1;TEMP;5"}, join(A.evts));
    Client B2(s, "B"); check("ID B знову вільний (HELLO OK)", !B2.res.empty() && ends(B2.res[0], "OK;" + std::to_string(s.pid)), join(B2.res));
    st = B2.cmd("STATS"); check("підписки B не відновлено", !st.empty() && !has(st, "B:TEMP"), st);
    A.quit(); B2.quit(); C.quit(); s.stop();
}

static void t6() {
    logs("== T6. Помічник Archive завершено (SIGKILL)");
    Server s("T6"); Client A(s, "A"), B(s, "B"), C(s, "C");
    check("до відмови PROBE працює", ends(C.cmd("PROBE before"), "OK;before"));
    B.cmd("SUB TEMP"); kill(s.helper, SIGKILL); pause_ms(200);
    for (string c : {"PROBE after", "PUB E1 TEMP 1"}) {
        double t = now(); string r = A.cmd(c); double ms = (now() - t) * 1000;
        check(c + " -> ERR HELPER_ERROR без зависання", ends(r, "ERR;HELPER_ERROR") && ms < 2000, r + ", " + std::to_string(ms) + " мс");
    }
    B.drain(); check("B не отримав події", B.evts.empty());
    string r = A.cmd("STATS"); check("STATS працює", has(r, "OK;BUILD=0,TEMP=0"), r);
    r = A.cmd("SUB BUILD"); check("SUB працює", ends(r, "OK;SUBSCRIBED"), r);
    check("сервер працює", waitpid(s.p->pid, nullptr, WNOHANG) == 0);
    A.quit(); B.quit(); C.quit(); s.stop();
    for (auto& x : csv(s.dir + "/journal.csv"))
        if (x["client_id"] == "-") logs("    журнал: " + x["request_or_event"] + ", " + x["operation"] + ", " + x["result"]);
}

static void t8() {
    logs("== T8. Повільний одержувач: клієнт підписався і перестав читати");
    Server s("T8"); Client A(s, "A"), B(s, "B", {"--rcvbuf", "2048"});
    B.cmd("SUB TEMP"); B.p.send("STALL"); A.cmd("SUB BUILD");
    auto slow = [&] { int n = 0; for (auto& x : csv(s.dir + "/journal.csv")) if (x["result"] == "SLOW_DISCONNECT") n++; return n; };
    bool all = true; int sent = 0;
    for (int i = 1; i < 600 && all; i++) {
        all = ends(A.cmd("PUB S" + std::to_string(i) + " TEMP " + string(60, 'v') + std::to_string(i), 15), "OK;ACCEPTED");
        sent++;
        if (i % 50 == 0 && slow()) break;
    }
    pause_ms(1500);
    check("B відключено як повільного (SLOW_DISCONNECT)", slow() >= 1);
    check("видавець A не завис, усі PUB OK", all, std::to_string(sent) + " запитів");
    string st = A.cmd("STATS"); check("B вилучено зі стану", !st.empty() && !has(st, "B:TEMP"), st);
    int n = 0;
    for (auto& x : csv(s.dir + "/journal.csv")) if (x["operation"] == "DISCONNECT" && x["client_id"] == "B") n++;
    check("DISCONNECT B у журналі", n == 1);
    A.quit(); B.p.kill_wait(); s.stop();
}

static double median(std::vector<double> v) { std::sort(v.begin(), v.end()); return v[v.size() / 2]; }

static void t7() {
    logs("== T7. Навантаження: 1, 5, 10 клієнтів x 50 PROBE, медіани з 5 запусків");
    Strings table;
    for (int N : {1, 5, 10}) {
        std::vector<double> T, rtt, tput, cpu, rss; long S = 0, E = 0;
        for (int rep = 0; rep < 5; rep++) {
            Server s("T7_N" + std::to_string(N) + "_r" + std::to_string(rep));
            Client ctrl(s, "A");
            std::vector<std::unique_ptr<Client>> bs;
            for (int i = 1; i <= N; i++) bs.push_back(std::make_unique<Client>(s, "L" + std::to_string(i), Strings{"--probes", "50"}));
            for (auto& b : bs) b->wait([&] { return has(join(b->lines), "READY"); }, 5);
            Strings d0 = split(ctrl.cmd("DIAG"), ';');
            for (auto& b : bs) b->p.send("GO");
            double start = 1e30, end = 0, sum = 0; long rs = 0, re = 0;
            for (auto& b : bs) {
                string bench;
                b->wait([&] { for (auto& l : b->lines) if (l.rfind("BENCH", 0) == 0) { bench = l; return true; } return false; }, 60);
                std::map<string, string> kv;
                for (auto& x : split(bench, ' ')) { size_t q = x.find('='); if (q != string::npos) kv[x.substr(0, q)] = x.substr(q + 1); }
                if (!kv.count("sum_rtt_ms")) { check("клієнт повернув результат BENCH", false); return; }
                rs += std::stol(kv["S"]); re += std::stol(kv["E"]); sum += std::stod(kv["sum_rtt_ms"]);
                start = std::min(start, std::stod(kv["start_ns"])); end = std::max(end, std::stod(kv["end_ns"]));
            }
            Strings d1 = split(ctrl.cmd("DIAG"), ';');
            for (auto& b : bs) b->p.send("BYE");
            for (auto& b : bs) b->p.wait_exit(5);
            ctrl.quit(); s.stop();
            double sec = (end - start) / 1e9;
            S = rs; E += re; T.push_back(sec * 1000); rtt.push_back(rs ? sum / rs : 0); tput.push_back(rs / sec);
            cpu.push_back((std::stod(d1[5]) - std::stod(d0[5])) / 1000); rss.push_back(std::stod(d1[6]));
        }
        check("N=" + std::to_string(N) + ": без помилок", E == 0 && S == 50 * N);
        char row[256];
        snprintf(row, sizeof row, "%-3d %ld/%-6ld %8.2f %10.3f %12.0f %8.2f %6.0f %8.0f", N, S, E, median(T), median(rtt), median(tput),
                 median(cpu), 100 * median(cpu) / median(T), median(rss));
        table.push_back(row);
    }
    logs("N   S/E         T,мс   RTT,мс      S/T,зап/с  CPU,мс  CPU,%  RAM,КБ");
    for (auto& r : table) logs(r);
}

int main() {
    signal(SIGPIPE, SIG_IGN);
    BASE = fs::read_symlink("/proc/self/exe").parent_path().string();
    OUT = BASE + "/artifacts";
    fs::remove_all(OUT); fs::create_directories(OUT);
    LOGF.open(OUT + "/test_log.txt");
    t1(); t2(); t3(); t4(); t5(); t6(); t8(); t7();
    logs(g_fail ? "\nПІДСУМОК: є помилки: " + std::to_string(g_fail) : "\nПІДСУМОК: усі перевірки пройдено");
    return g_fail != 0;
}
