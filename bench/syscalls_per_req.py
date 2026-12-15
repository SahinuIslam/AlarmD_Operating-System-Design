#!/usr/bin/env python3
"""Syscalls and context switches PER REQUEST, measured with v6's built-in counters
(works without strace/perf, e.g. WSL2 / containers). Output: results/syscalls.csv
Usage: python3 bench/syscalls_per_req.py [duration_s] [connections]"""
import json, os, subprocess, sys, time, urllib.request
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
DUR = int(sys.argv[1]) if len(sys.argv) > 1 else 4
CONNS = sys.argv[2] if len(sys.argv) > 2 else "32"
PORT = 18097
CONFIGS = [("keepalive ON (default)", [], ["-k"]), ("keepalive OFF", ["--keepalive", "0"], [])]
rows = []
def stats(): return json.loads(urllib.request.urlopen(f"http://127.0.0.1:{PORT}/__stats", timeout=3).read())
for label, sflags, cflags in CONFIGS:
    for url in ("/1k.html", "/100k.html", "/1m.bin"):
        srv = subprocess.Popen([os.path.join(ROOT, "bin/v6_hybrid"), "-p", str(PORT), "-r", os.path.join(ROOT, "www"), *sflags],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(0.8)
        time.sleep(0.6); a = stats()
        subprocess.run([os.path.join(ROOT, "bin/loadgen"), "-c", CONNS, "-d", str(DUR), "-u", url, "-p", str(PORT), *cflags], capture_output=True)
        time.sleep(0.8); b = stats()                     # counters publish every 0.5 s
        n = max(1, b["requests"] - a["requests"])
        d = lambda k1, k2=None: (b[k1][k2] - a[k1][k2]) if k2 else (b[k1] - a[k1])
        sc = {k: d("syscalls", k) / n for k in b["syscalls"]}
        row = [label, url, n, round(sum(sc.values()), 2), *[round(v, 3) for v in sc.values()],
               round(d("ctx_switches", "voluntary") / n, 4), round(d("ctx_switches", "involuntary") / n, 4)]
        rows.append(row)
        srv.terminate(); srv.wait()
hdr = ["config", "url", "requests", "syscalls_per_req", "accept4", "read", "send_writev_sendfile", "epoll_wait", "vol_ctxsw_per_req", "invol_ctxsw_per_req"]
os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
with open(os.path.join(ROOT, "results", "syscalls.csv"), "w") as f:
    f.write(",".join(hdr) + "\n"); [f.write(",".join(map(str, r)) + "\n") for r in rows]
print(f"{'config':24} {'url':11} {'reqs':>8} {'sc/req':>7} {'accept':>7} {'read':>6} {'send':>6} {'epoll':>6}")
for r in rows: print(f"{r[0]:24} {r[1]:11} {r[2]:8d} {r[3]:7.2f} {r[4]:7.3f} {r[5]:6.3f} {r[6]:6.3f} {r[7]:6.3f}")
