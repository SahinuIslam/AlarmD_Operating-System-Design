#!/usr/bin/env python3
"""Benchmark alarmd engines: CPU, wake-ups and lateness while N alarms are pending and
~RATE real-time alarms/s keep ringing.   python3 bench/alarm_bench.py
Env: DUR=10 (s measured)  WARM=3  SIZES="1000 10000 100000 1000000"  RATE=200  RUNS=1
Output: results/alarm_bench.csv"""
import csv, json, os, subprocess, sys, time, urllib.request

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
BIN = os.path.join(ROOT, "bin", "alarmd")
DUR = float(os.environ.get("DUR", 10)); WARM = float(os.environ.get("WARM", 3))
SIZES = [int(x) for x in os.environ.get("SIZES", "1000 10000 100000 1000000").split()]
RATE = int(os.environ.get("RATE", 200)); RUNS = int(os.environ.get("RUNS", 1))
PORT = 18140
CONFIGS = [
    ("naive-1ms",         "naive",   ["--tick-ms", "1"]),
    ("naive-10ms",        "naive",   ["--tick-ms", "10"]),
    ("naive-100ms",       "naive",   ["--tick-ms", "100"]),
    ("heap-thread",       "heap",    []),
    ("timerfd",           "timerfd", []),
    ("timerfd+5ms-slack", "timerfd", ["--slack-ms", "5"]),
]
def stats():
    return json.loads(urllib.request.urlopen(f"http://127.0.0.1:{PORT}/api/stats", timeout=10).read())

os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
out = os.path.join(ROOT, "results", "alarm_bench.csv")
cols = ["config", "engine", "pending", "rate", "run", "engine_cpu_pct", "process_cpu_pct", "wakeups_per_s",
        "avg_late_us", "p99_late_us", "max_late_us", "rss_mb", "fired_per_s"]
rows = []
for n in SIZES:
    for name, engine, extra in CONFIGS:
        for run in range(1, RUNS + 1):
            p = subprocess.Popen([BIN, "-p", str(PORT), "--engine", engine, *extra, "--preload", str(n), "--rate", str(RATE),
                                  "--ui", os.path.join(ROOT, "alarm_ui")], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                for _ in range(100):
                    try: stats(); break
                    except Exception: time.sleep(0.1)
                time.sleep(WARM)
                a = stats(); t0 = time.time()
                time.sleep(DUR)
                b = stats(); dt = time.time() - t0
                dc = b["lateness"]["count"] - a["lateness"]["count"]
                avg = ((b["lateness"]["avg_us"] * b["lateness"]["count"] - a["lateness"]["avg_us"] * a["lateness"]["count"]) / dc) if dc else 0
                row = [name, engine, n, RATE, run,
                       round((b["engine_cpu_s"] - a["engine_cpu_s"]) / dt * 100, 3),
                       round((b["process_cpu_s"] - a["process_cpu_s"]) / dt * 100, 3),
                       round((b["wakeups"] - a["wakeups"]) / dt, 1), round(avg, 1),
                       b["lateness"]["p99_us"], b["lateness"]["max_us"], b["rss_mb"], round(dc / dt, 1)]
                rows.append(row)
                print(f"{name:18} N={n:>8} run={run}  engine_cpu={row[5]:7.2f}%  wakeups/s={row[7]:8.1f}  avg_late={row[8]:9.1f} us  p99={row[9]:9.0f} us  rss={row[11]} MB", flush=True)
            finally:
                p.terminate(); p.wait()
with open(out, "w", newline="") as f:
    w = csv.writer(f); w.writerow(cols); w.writerows(rows)
print("wrote", out)
