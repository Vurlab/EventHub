// Спільні утиліти: повна передача, читання рядків з потоку байтів, час, розбір.
#pragma once
#include <cerrno>
#include <ctime>
#include <string>
#include <vector>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

inline bool send_all(int fd, const char* b, size_t n, bool sock) {
    while (n) {
        ssize_t k = sock ? send(fd, b, n, MSG_NOSIGNAL) : write(fd, b, n);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) return false;
        b += k; n -= static_cast<size_t>(k);
    }
    return true;
}
inline bool send_line(int fd, const std::string& s, bool sock) {
    std::string t = s + "\n";
    return send_all(fd, t.data(), t.size(), sock);
}

// Накопичує байти, віддає рядок до LF. 1 - рядок, 0 - EOF, -1 - помилка,
// -2 - рядок довший за maxlen, -3 - тайм-аут.
struct LineReader {
    std::string buf;
    size_t maxlen;
    explicit LineReader(size_t m) : maxlen(m) {}
    int next(int fd, std::string& line, bool sock, int timeout_ms = -1) {
        for (;;) {
            size_t p = buf.find('\n');
            if (p != std::string::npos) {
                if (p + 1 > maxlen) return -2;
                line = buf.substr(0, p);
                buf.erase(0, p + 1);
                if (!line.empty() && line.back() == '\r') line.pop_back();
                return 1;
            }
            if (buf.size() >= maxlen) return -2;
            if (timeout_ms >= 0) {
                pollfd pf{fd, POLLIN, 0};
                int pr = poll(&pf, 1, timeout_ms);
                if (pr == 0) return -3;
                if (pr < 0) { if (errno == EINTR) continue; return -1; }
            }
            char tmp[1024];
            ssize_t n = sock ? recv(fd, tmp, sizeof tmp, 0) : read(fd, tmp, sizeof tmp);
            if (n == 0) return 0;
            if (n < 0) { if (errno == EINTR) continue; return -1; }
            buf.append(tmp, static_cast<size_t>(n));
        }
    }
};

inline std::vector<std::string> split(const std::string& s, char d = ';') {
    std::vector<std::string> r; size_t i = 0;
    for (;;) {
        size_t p = s.find(d, i);
        if (p == std::string::npos) { r.push_back(s.substr(i)); break; }
        r.push_back(s.substr(i, p - i)); i = p + 1;
    }
    return r;
}
inline std::string ts() {
    timespec t; clock_gettime(CLOCK_REALTIME, &t);
    tm l; localtime_r(&t.tv_sec, &l);
    char b[40]; strftime(b, sizeof b, "%H:%M:%S", &l);
    char o[64]; snprintf(o, sizeof o, "%s.%03d", b, static_cast<int>((t.tv_nsec / 1000000) % 1000));
    return o;
}
inline long long mono_ns() {
    timespec t; clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1000000000LL + t.tv_nsec;
}
