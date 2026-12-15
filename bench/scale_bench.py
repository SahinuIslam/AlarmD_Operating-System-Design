#!/usr/bin/env python3
"""Multi-core scaling: requests/s for 1, 2, 4 ... I/O worker threads.  python3 bench/scale_bench.py [seconds] [clients]
Two workloads: GET /api/health (no shared state) and POST /api/alarms (shared alarm store, one mutex)."""
import json, os, socket, subprocess, sys, time
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
BIN = os.path.join(ROOT, "bin", "alarmd"); PL = os.path.join(ROOT, "bin", "postload"); PORT = 18160
DUR = sys.argv[1] if len(sys.argv) > 1 else "4"; CL = sys.argv[2] if len(sys.argv) > 2 else "32"
ncpu = os.cpu_count(); counts = sorted({1, 2, 4, min(8, max(1, ncpu))} )
res = []
for work in ("get", "post"):
    for t in counts:
        srv = subprocess.Popen([BIN, "-p", str(PORT), "--threads", str(t), "--ui", os.path.join(ROOT, "alarm_ui")], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(100):
            try: socket.create_connection(("127.0.0.1", PORT), timeout=.2).close(); break
            except OSError: time.sleep(.05)
        best = 0; p99 = 0
        for _ in range(2):
            o = subprocess.run([PL, str(PORT), DUR, CL, work], capture_output=True, text=True).stdout.split()
            if float(o[0]) > best: best, p99 = float(o[0]), float(o[2])
        srv.kill(); srv.wait()
        res.append(dict(workload=work, threads=t, rps=best, p99_ms=p99))
        print(f"{work:5s} threads={t}  {best:9.0f} req/s   p99 {p99:6.2f} ms")
base = {w: next(r["rps"] for r in res if r["workload"] == w and r["threads"] == 1) for w in ("get", "post")}
for r in res: r["speedup"] = r["rps"] / base[r["workload"]]
json.dump(dict(cpus=ncpu, clients=int(CL), results=res), open(os.path.join(ROOT, "results", "scale_bench.json"), "w"), indent=1)
print(f"({ncpu} CPUs available; the load generator shares them with the server)")
