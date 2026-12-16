// Archive: допоміжний процес. stdin - команди сервера, stdout - ACK/ERR, stderr - діагностика.
#include <cstdio>
#include <cstring>
#include <set>
#include "common.h"

int main(int argc, char** argv) {
    const char* out = "events.csv";
    for (int i = 1; i + 1 < argc; ++i) if (!strcmp(argv[i], "--out")) out = argv[i + 1];
    FILE* f = fopen(out, "w");
    if (!f) { perror("archive: fopen"); return 2; }
    fprintf(f, "event_id,topic,value,time,archive_pid\n"); fflush(f);
    fprintf(stderr, "[archive pid=%d] started, file=%s\n", getpid(), out);
    std::set<std::string> seen;
    LineReader lr(512);
    std::string line;
    for (;;) {
        int r = lr.next(0, line, false);
        if (r <= 0) { fprintf(stderr, "[archive] stdin closed (r=%d), exit\n", r); break; }
        auto p = split(line);
        std::string reply;
        if (p[0] == "END") break;
        else if (p[0] == "PROBE" && p.size() == 2) reply = "ACK;" + p[1];
        else if (p[0] == "PUB" && p.size() == 4) {
            if (!seen.insert(p[1]).second) reply = "ERR;" + p[1] + ";DUP";
            else {
                fprintf(f, "%s,%s,%s,%s,%d\n", p[1].c_str(), p[2].c_str(), p[3].c_str(), ts().c_str(), getpid());
                fflush(f);
                reply = "ACK;" + p[1];
            }
        } else reply = "ERR;?;BAD";
        if (!send_line(1, reply, false)) { fprintf(stderr, "[archive] stdout closed\n"); break; }
    }
    fclose(f);
    return 0;
}
