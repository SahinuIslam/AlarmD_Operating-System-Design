#!/usr/bin/env python3
"""Durability benchmark: alarms created per second and latency for each durability mode,
plus crash-recovery time.  python3 bench/wal_bench.py [seconds] [clients]"""
import http.client, json, os, shutil, signal, socket, subprocess, sys, tempfile, threading, time
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
BIN = os.path.join(ROOT, "bin", "alarmd"); PORT = 18150
DUR = float(sys.argv[1]) if len(sys.argv) > 1 else 4
CLIENTS = int(sys.argv[2]) if len(sys.argv) > 2 else 16

def start(*a):
    p = subprocess.Popen([BIN, "-p", str(PORT), "--ui", os.path.join(ROOT, "alarm_ui"), *a], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(100):
        try: socket.create_connection(("127.0.0.1", PORT), timeout=.2).close(); break
        except OSError: time.sleep(.05)
    return p
def stats():
    c = http.client.HTTPConnection("127.0.0.1", PORT); c.request("GET", "/api/stats"); return json.loads(c.getresponse().read())

def load(dur):
    out = subprocess.run([os.path.join(ROOT, "bin", "postload"), str(PORT), str(int(dur)), str(CLIENTS)], capture_output=True, text=True).stdout.split()
    return float(out[0]), float(out[1]), float(out[2])

rows = []
for mode in ("none", "os", "periodic", "group", "fsync"):
    d = tempfile.mkdtemp() if mode != "none" else None
    srv = start(*(["--data-dir", d, "--durability", mode] if d else []))
    try:
        ops, p50, p99 = load(DUR); s = stats()["wal"]
        rows.append(dict(mode=mode, ops=ops, p50=p50, p99=p99, syncs=s["syncs"], records=s["records"], max_group=s["max_group"]))
        print(f"{mode:9s} {ops:8.0f} req/s  p50 {p50:6.2f} ms  p99 {p99:6.2f} ms  fsyncs {s['syncs']:6d}  records/fsync {s['records']/max(1,s['syncs']):6.1f}")
    finally:
        srv.kill(); srv.wait()
        if d and mode == "group":
            pass
        if d: shutil.rmtree(d, ignore_errors=True)

# crash recovery time vs number of alarms (group mode: every acknowledged alarm must come back)
rec = []
for n in (1000, 10000, 100000):
    d = tempfile.mkdtemp(); srv = start("--data-dir", d, "--durability", "group")
    c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=10)
    for i in range(n):
        c.request("POST", "/api/alarms?in=86400&label=r"); c.getresponse().read()
        if i % 100 == 99: c.close(); c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=10)
    srv.kill(); srv.wait()
    t = time.time(); srv = start("--data-dir", d, "--durability", "group"); up = time.time() - t
    w = stats()["wal"]; rec.append(dict(n=n, recovered=w["recovered"], ms=w["recovery_ms"], up=up))
    print(f"recover {n:7d} alarms: replay {w['recovery_ms']:8.2f} ms (recovered {w['recovered']} of {n} acknowledged)")
    assert w["recovered"] == n, "lost an acknowledged alarm!"
    srv.kill(); srv.wait(); shutil.rmtree(d, ignore_errors=True)
os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
json.dump(dict(clients=CLIENTS, modes=rows, recovery=rec), open(os.path.join(ROOT, "results", "wal_bench.json"), "w"), indent=1)
