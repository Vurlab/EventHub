#!/usr/bin/env python3
"""Тестовий координатор EventHub: T1-T8. Клієнти, сервер і Archive - окремі процеси C++."""
import subprocess, threading, time, os, json, signal, socket, shutil, statistics, sys, csv

BASE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(BASE, "artifacts"); shutil.rmtree(OUT, ignore_errors=True); os.makedirs(OUT)
R = {}; LOG = open(os.path.join(OUT, "test_log.txt"), "w")
_port = [51000]
def newport(): _port[0] += 1; return _port[0]
def log(*a):
    s = " ".join(str(x) for x in a); print(s); LOG.write(s + "\n"); LOG.flush()

class Server:
    def __init__(self, name):
        self.dir = os.path.join(OUT, name); os.makedirs(self.dir); self.port = newport()
        self.p = subprocess.Popen([f"{BASE}/server", "--port", str(self.port), "--archive", f"{BASE}/archive",
                                   "--out", "events.csv", "--journal", "journal.csv"], cwd=self.dir,
                                  stdout=subprocess.PIPE, stderr=open(os.path.join(self.dir, "stderr.txt"), "w"), text=True)
        line = self.p.stdout.readline().strip()   # broker pid=.. port=.. archive_pid=..
        kv = dict(x.split("=") for x in line.split()[1:])
        self.pid = int(kv["pid"]); self.helper = int(kv["archive_pid"])
    def stop(self):
        self.p.send_signal(signal.SIGTERM); self.p.wait(timeout=10)
    def read(self, f): return open(os.path.join(self.dir, f)).read()

class Client:
    def __init__(self, srv, cid, extra=()):
        self.id = cid; self.lines = []; self.evts = []; self.res = []; self.cv = threading.Condition(); self.info = None
        self.p = subprocess.Popen([f"{BASE}/client", "--port", str(srv.port), "--id", cid, *extra], stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, text=True, bufsize=1)
        self.pid = self.p.pid
        threading.Thread(target=self._rd, daemon=True).start()
        self._wait(lambda: self.info or self.p.poll() is not None, 5)
    def _rd(self):
        for l in self.p.stdout:
            l = l.rstrip("\n")
            with self.cv:
                self.lines.append(l)
                if l.startswith("<< RES;"): self.res.append(l[3:])
                elif l.startswith("<< EVT;"): self.evts.append(l[3:])
                elif l.startswith("INFO"): self.info = l
                self.cv.notify_all()
    def _wait(self, pred, t):
        end = time.time() + t
        with self.cv:
            while not pred():
                r = end - time.time()
                if r <= 0: return False
                self.cv.wait(r)
        return True
    def cmd(self, line, t=12):
        n = len(self.res); self.p.stdin.write(line + "\n"); self.p.stdin.flush()
        ok = self._wait(lambda: len(self.res) > n, t)
        return self.res[n] if ok else None
    def wait_evts(self, n, t=5): return self._wait(lambda: len(self.evts) >= n, t)
    def quit(self):
        try: self.cmd("QUIT", 3)
        except Exception: pass
        try: self.p.wait(timeout=3)
        except Exception: self.p.kill()

def csv_rows(path): return list(csv.DictReader(open(path)))
def check(name, cond, detail=""):
    log(("  [OK]   " if cond else "  [FAIL] ") + name + (f"  ({detail})" if detail else "")); return bool(cond)
def ps_of(pids):
    return subprocess.run(["ps", "-o", "pid,ppid,etimes,rss,args", "-p", ",".join(map(str, pids))], capture_output=True, text=True).stdout

# ------------------------------------------------------------------ T1
def t1():
    log("== T1. IPC: A, B, C підключені одночасно, PROBE через сервер і Archive")
    s = Server("T1"); cl = [Client(s, i) for i in "ABC"]; ok = True; probes = {}
    for c in cl:
        r = c.cmd(f"PROBE tok_{c.id}1"); probes[c.id] = r; ok &= check(f"PROBE від {c.id}", r and r.endswith(f"OK;tok_{c.id}1"), r)
    d = cl[0].cmd("DIAG").split(";")
    pids = {"broker": s.pid, "archive": s.helper, "A": cl[0].pid, "B": cl[1].pid, "C": cl[2].pid}
    ps = ps_of(pids.values()); log(ps)
    alive = all(os.path.exists(f"/proc/{p}") for p in pids.values())
    ok &= check("5 різних PID одночасно", len(set(pids.values())) == 5 and alive, str(pids))
    ok &= check("DIAG збігається з PID сервера й Archive", int(d[3]) == s.pid and int(d[4]) == s.helper)
    for c in cl: c.quit()
    s.stop(); R["T1"] = {"ok": bool(ok), "pids": pids, "ps": ps, "probes": probes}

# ------------------------------------------------------------------ T2
def t2():
    log("== T2. Контрольний сценарій варіанта 1")
    s = Server("T2"); A, B, C = (Client(s, i) for i in "ABC"); ok = True; tr = []
    def do(c, l):
        r = c.cmd(l); tr.append(f"{c.id}: {l}  ->  {r}"); log("   ", tr[-1]); return r
    do(A, "SUB TEMP"); do(B, "SUB BUILD")
    do(C, "PUB E1 TEMP 21"); do(C, "PUB E2 BUILD OK"); do(C, "PUB E3 TEMP 23")
    ok &= check("A отримав E1,E3 без POLL", A.wait_evts(2) and A.evts == ["EVT;EVENT;E1;TEMP;21", "EVT;EVENT;E3;TEMP;23"], str(A.evts))
    ok &= check("B отримав E2", B.wait_evts(1) and B.evts == ["EVT;EVENT;E2;BUILD;OK"], str(B.evts))
    do(A, "UNSUB TEMP"); do(C, "PUB E4 TEMP 25"); time.sleep(0.4)
    ok &= check("A не отримав E4", len(A.evts) == 2, str(A.evts))
    r = do(C, "PUB E2 BUILD OK"); ok &= check("повтор E2 -> ERR DUPLICATE", r.endswith("ERR;DUPLICATE"), r)
    r = do(C, "STATS"); ok &= check("STATS TEMP=3, BUILD=1", "BUILD=1,TEMP=3" in r, r)
    for c in (A, B, C): c.quit()
    s.stop()
    rows = csv_rows(f"{s.dir}/events.csv"); ids = [x["event_id"] for x in rows]
    ok &= check("events.csv: E1,E2,E3,E4 по одному разу", ids == ["E1", "E2", "E3", "E4"], str(ids))
    j = csv_rows(f"{s.dir}/journal.csv"); dl = [(x["client_id"], x["request_or_event"]) for x in j if x["operation"] == "DELIVER"]
    ok &= check("журнал доставки: A-E1,A-E3,B-E2", sorted(dl) == [("A", "EVT:E1"), ("A", "EVT:E3"), ("B", "EVT:E2")], str(dl))
    R["T2"] = {"ok": bool(ok), "transcript": tr, "events": rows, "deliveries": dl}

# ------------------------------------------------------------------ T3
def t3():
    log("== T3. Конкурентність: A і B публікують одночасно, C запитує стан")
    s = Server("T3"); A, B, C = (Client(s, i) for i in "ABC"); ok = True
    C.cmd("SUB TEMP"); C.cmd("SUB BUILD")
    bar = threading.Barrier(3); out = {}
    def pub(c, pref, topic):
        bar.wait(); out[c.id] = [c.cmd(f"PUB {pref}{i} {topic} {i}") for i in range(1, 11)]
        out[c.id + "_dup"] = c.cmd("PUB DUP1 TEMP 1")
    def probe():
        bar.wait(); out["C"] = [C.cmd(f"PROBE c{i}") for i in range(1, 16)] + [C.cmd("STATS")]
    th = [threading.Thread(target=pub, args=(A, "X", "TEMP")), threading.Thread(target=pub, args=(B, "Y", "BUILD")), threading.Thread(target=probe)]
    [t.start() for t in th]; [t.join() for t in th]
    dups = [out["A_dup"], out["B_dup"]]
    ok &= check("гонка за один ID: рівно один OK, інший DUPLICATE", sum(d.endswith("OK;ACCEPTED") for d in dups) == 1 and sum(d.endswith("ERR;DUPLICATE") for d in dups) == 1, str(dups))
    ok &= check("усі 20 публікацій прийняті", all(r.endswith("OK;ACCEPTED") for r in out["A"] + out["B"]))
    ok &= check("усі PROBE від C успішні під час гонки", all(r and ";OK;c" in r for r in out["C"][:-1]))
    st = C.cmd("STATS"); ok &= check("STATS узгоджений: TEMP=11, BUILD=10", "BUILD=10,TEMP=11" in st, st)
    ok &= check("C отримав усі 21 подію", C.wait_evts(21, 6), f"{len(C.evts)}")
    tx = [e.split(";")[2] for e in C.evts if ";TEMP;" in e and e.split(";")[2].startswith("X")]
    by = [e.split(";")[2] for e in C.evts if e.split(";")[2].startswith("Y")]
    ok &= check("порядок подій кожного видавця збережено", tx == [f"X{i}" for i in range(1, 11)] and by == [f"Y{i}" for i in range(1, 11)])
    for c in (A, B, C): c.quit()
    s.stop(); rows = csv_rows(f"{s.dir}/events.csv"); ids = [x["event_id"] for x in rows]
    ok &= check("events.csv: 21 унікальний запис", len(ids) == 21 and len(set(ids)) == 21, f"{len(ids)}/{len(set(ids))}")
    R["T3"] = {"ok": bool(ok), "dups": dups, "stats": st, "events_in_csv": len(ids)}

# ------------------------------------------------------------------ T4
def raw(port, chunks, wait=0.5):
    so = socket.create_connection(("127.0.0.1", port)); so.settimeout(2); got = b""
    for ch in chunks: so.sendall(ch); time.sleep(0.15)
    time.sleep(wait)
    try:
        while True:
            d = so.recv(4096)
            if not d: got += b"<EOF>"; break
            got += d
    except socket.timeout: pass
    so.close(); return got.decode(errors="replace")
def t4():
    log("== T4. Валідація")
    s = Server("T4"); A, B, C = (Client(s, i) for i in "ABC"); ok = True; tr = []
    def do(c, l, exp):
        r = c.cmd(l); tr.append(f"{c.id}: {l}  ->  {r}"); ok_ = check(l + " -> " + exp, r and r.endswith(exp), r); return ok_
    ok &= do(A, "FOO bar", "ERR;UNKNOWN_OP")
    ok &= do(A, "SUB HUMIDITY", "ERR;BAD_REQUEST")
    ok &= do(A, "PUB E1 TEMP", "ERR;BAD_REQUEST")
    ok &= do(A, "PUB E1 TEMP 20", "OK;ACCEPTED")
    ok &= do(B, "PUB E1 TEMP 99", "ERR;DUPLICATE")
    ok &= do(A, "UNSUB BUILD", "ERR;NOT_FOUND")
    ok &= do(A, "SUB TEMP", "OK;SUBSCRIBED"); ok &= do(A, "SUB TEMP", "OK;ALREADY")
    d = subprocess.run([f"{BASE}/client", "--port", str(s.port), "--id", "A"], input="", capture_output=True, text=True, timeout=5).stdout
    tr.append("повторний HELLO з ID=A -> " + d.strip().replace("\n", " | ")); ok &= check("повторний ID A відхилено (DUPLICATE)", "ERR;DUPLICATE" in d, d.strip())
    g = raw(s.port, [b"garbage\n"]); tr.append(f"raw 'garbage' -> {g.strip()}"); ok &= check("сміттєвий кадр -> BAD_REQUEST", "ERR;BAD_REQUEST" in g, g.strip())
    g = raw(s.port, [b"REQ;1;L1;HELLO\n", b"REQ;2;L1;PROBE;" + b"x" * 600 + b"\n"]); tr.append(f"raw 600+ байт -> {g.strip()[:80]}")
    ok &= check("надмірний кадр -> BAD_REQUEST і розрив", "ERR;BAD_REQUEST" in g and "<EOF>" in g, g.strip()[:80])
    g = raw(s.port, [b"REQ;1;L2;HE", b"LLO\nREQ;2;L2;PRO", b"BE;zz\n"]); tr.append(f"raw фрагментація -> {g.strip()}")
    ok &= check("фрагментований кадр зібрано правильно", "RES;1;OK;" in g and "RES;2;OK;zz" in g, g.strip())
    g = raw(s.port, [b"REQ;1;L3;PROBE;t\n"]); ok &= check("запит до HELLO -> BAD_STATE", "ERR;BAD_STATE" in g, g.strip())
    ok &= do(C, "PROBE alive", "OK;alive"); ok &= do(A, "STATS", "OK;BUILD=0,TEMP=1;A:TEMP")
    for c in (A, B, C): c.quit()
    s.stop(); R["T4"] = {"ok": bool(ok), "transcript": tr}

# ------------------------------------------------------------------ T5
def t5():
    log("== T5. Розрив: клієнт B закрито без QUIT")
    s = Server("T5"); A, B, C = (Client(s, i) for i in "ABC"); ok = True
    B.cmd("SUB TEMP"); A.cmd("SUB TEMP")
    st0 = A.cmd("STATS"); log("   до розриву:", st0)
    B.p.kill(); B.p.wait(); time.sleep(0.3)   # SIGKILL: ні QUIT, ні закриття сокета в коді клієнта
    st1 = A.cmd("STATS"); ok &= check("B зник зі списку підписок", ";A:TEMP" in st1 and "B:TEMP" not in st1, st1)
    j = csv_rows(f"{s.dir}/journal.csv"); d = [x for x in j if x["operation"] == "DISCONNECT" and x["client_id"] == "B"]
    ok &= check("журнал: DISCONNECT B (EOF)", len(d) == 1 and d[0]["result"] == "EOF", str(d))
    r = C.cmd("PUB E1 TEMP 5"); ok &= check("C публікує, сервер працює", r.endswith("OK;ACCEPTED"), r)
    ok &= check("A отримав подію", A.wait_evts(1) and A.evts == ["EVT;EVENT;E1;TEMP;5"], str(A.evts))
    B2 = Client(s, "B"); ok &= check("ID B знову вільний (HELLO OK)", B2.res and B2.res[0].endswith(f"OK;{s.pid}"), str(B2.res))
    st2 = B2.cmd("STATS"); ok &= check("після повторного входу підписки B не відновлено", "B:TEMP" not in st2, st2)
    for c in (A, B2, C): c.quit()
    s.stop(); R["T5"] = {"ok": bool(ok), "stats_before": st0, "stats_after": st1, "journal_disconnect": d}

# ------------------------------------------------------------------ T6
def t6():
    log("== T6. Помічник: Archive завершено (SIGKILL)")
    s = Server("T6"); A, B, C = (Client(s, i) for i in "ABC"); ok = True
    ok &= check("до відмови PROBE працює", C.cmd("PROBE before").endswith("OK;before"))
    B.cmd("SUB TEMP"); os.kill(s.helper, signal.SIGKILL); time.sleep(0.2)
    t = time.monotonic(); r1 = A.cmd("PROBE after"); dt1 = time.monotonic() - t
    ok &= check("PROBE -> ERR HELPER_ERROR без зависання", r1 and r1.endswith("ERR;HELPER_ERROR") and dt1 < 2, f"{r1}, {dt1*1000:.1f} мс")
    t = time.monotonic(); r2 = A.cmd("PUB E1 TEMP 1"); dt2 = time.monotonic() - t
    ok &= check("PUB -> ERR HELPER_ERROR, подія не розіслана", r2 and r2.endswith("ERR;HELPER_ERROR") and dt2 < 2, f"{r2}, {dt2*1000:.1f} мс")
    time.sleep(0.3); ok &= check("B не отримав події", len(B.evts) == 0)
    r3 = A.cmd("STATS"); ok &= check("безпечні операції працюють (STATS)", r3 and "OK;BUILD=0,TEMP=0" in r3, r3)
    r4 = A.cmd("SUB BUILD"); ok &= check("безпечні операції працюють (SUB)", r4 and r4.endswith("OK;SUBSCRIBED"), r4)
    ok &= check("сервер працює", s.p.poll() is None)
    for c in (A, B, C): c.quit()
    s.stop(); j = csv_rows(f"{s.dir}/journal.csv"); h = [x for x in j if x["client_id"] == "-" and x["operation"] in ("READ", "WRITE", "HELPER_EXIT")]
    log("   журнал:", [(x["request_or_event"], x["operation"], x["result"]) for x in h])
    R["T6"] = {"ok": bool(ok), "probe": r1, "probe_ms": round(dt1 * 1000, 1), "pub": r2, "pub_ms": round(dt2 * 1000, 1), "journal": [(x["request_or_event"], x["operation"], x["result"]) for x in h]}

# ------------------------------------------------------------------ T8 (додатково)
def t8():
    log("== T8 (додатково). Повільний одержувач: клієнт підписався і перестав читати")
    s = Server("T8"); A, B = Client(s, "A"), Client(s, "B", ("--rcvbuf", "2048")); ok = True
    B.cmd("SUB TEMP"); B.p.stdin.write("STALL\n"); B.p.stdin.flush(); A.cmd("SUB BUILD")
    t0 = time.monotonic(); n = 0; res = []
    for i in range(1, 600):
        r = A.cmd(f"PUB S{i} TEMP {'v' * 60}{i}", 15); res.append(r)
        if r is None or not r.endswith("OK;ACCEPTED"): break
        j = csv_rows(f"{s.dir}/journal.csv") if i % 50 == 0 else []
        if any(x["client_id"] == "B" and x["result"] == "SLOW_DISCONNECT" for x in j): n = i; break
        n = i
    time.sleep(1.5)
    j = csv_rows(f"{s.dir}/journal.csv"); slow = [x for x in j if x["result"] == "SLOW_DISCONNECT"]; dis = [x for x in j if x["operation"] == "DISCONNECT" and x["client_id"] == "B"]
    ok &= check("B відключено як повільного (журнал SLOW_DISCONNECT)", len(slow) >= 1, f"{len(slow)}")
    ok &= check("видавець A не завис, усі PUB OK", all(r and r.endswith("OK;ACCEPTED") for r in res), f"{len(res)} запитів")
    st = A.cmd("STATS"); ok &= check("B вилучено зі стану", "B:TEMP" not in st, st)
    ok &= check("DISCONNECT B у журналі", len(dis) == 1, str(dis))
    A.quit(); B.p.kill(); s.stop(); R["T8"] = {"ok": bool(ok), "published": len(res), "slow_log": len(slow)}

# ------------------------------------------------------------------ T7
def t7(reps=5):
    log("== T7. Навантаження: 1, 5, 10 клієнтів x 50 PROBE")
    table = {}
    for N in (1, 5, 10):
        runs = []
        for rep in range(reps):
            s = Server(f"T7_N{N}_r{rep}"); ctrl = Client(s, "A")
            bs = [Client(s, f"L{i+1}", ("--probes", "50")) for i in range(N)]
            for b in bs: b._wait(lambda: "READY" in b.lines, 5)
            d0 = ctrl.cmd("DIAG").split(";"); cpu0 = int(d0[5])
            for b in bs: b.p.stdin.write("GO\n"); b.p.stdin.flush()
            for b in bs: b._wait(lambda: any(l.startswith("BENCH") for l in b.lines), 60)
            d1 = ctrl.cmd("DIAG").split(";"); cpu1, rss = int(d1[5]), int(d1[6])
            S = E = 0; st = []; en = []; sr = 0.0
            for b in bs:
                l = [x for x in b.lines if x.startswith("BENCH")][0]; kv = dict(x.split("=") for x in l.split()[1:])
                S += int(kv["S"]); E += int(kv["E"]); st.append(int(kv["start_ns"])); en.append(int(kv["end_ns"])); sr += float(kv["sum_rtt_ms"])
            T = (max(en) - min(st)) / 1e9
            for b in bs: b.p.stdin.write("BYE\n"); b.p.stdin.flush()
            for b in bs: b.p.wait(timeout=5)
            ctrl.quit(); s.stop()
            run = {"S": S, "E": E, "T": T, "rtt": sr / S if S else None, "tput": S / T, "cpu_ms": (cpu1 - cpu0) / 1000, "rss_kb": rss}
            runs.append(run); log(f"   N={N} run{rep+1}: {run}")
        med = lambda k: statistics.median(r[k] for r in runs)
        table[N] = {"S": runs[0]["S"], "E": runs[0]["E"], "T": med("T"), "rtt": med("rtt"), "tput": med("tput"), "cpu_ms": med("cpu_ms"),
                    "rss_kb": med("rss_kb"), "cpu_pct": 100 * med("cpu_ms") / 1000 / med("T"), "runs": runs}
    R["T7"] = {"ok": all(v["E"] == 0 and v["S"] == 50 * n for n, v in table.items()), "table": table}

if __name__ == "__main__":
    for f in (t1, t2, t3, t4, t5, t6, t8, t7): f()
    R["summary"] = {k: v["ok"] for k, v in R.items()}
    json.dump(R, open(os.path.join(OUT, "results.json"), "w"), ensure_ascii=False, indent=1)
    log("\nПІДСУМОК:", R["summary"])
