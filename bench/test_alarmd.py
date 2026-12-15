#!/usr/bin/env python3
"""Behaviour tests for alarmd, run against all three engines.  python3 bench/test_alarmd.py"""
import http.client, json, os, signal, socket, subprocess, sys, threading, time, tempfile

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
BIN = os.environ.get("ALARMD_BIN", os.path.join(ROOT, "bin", "alarmd"))
PORT = 18130
fails = 0

def check(name, cond, extra=""):
    global fails
    print(("  PASS " if cond else "  FAIL ") + name + (f"  [{extra}]" if (extra and not cond) else ""))
    if not cond: fails += 1

def call(method, path):
    c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=5)
    c.request(method, path)
    r = c.getresponse(); body = r.read(); c.close()
    try: return r.status, json.loads(body)
    except Exception: return r.status, body

class Events:
    """Collects Server-Sent Events in a background thread."""
    def __init__(self):
        self.items = []; self.s = socket.create_connection(("127.0.0.1", PORT), timeout=5)
        self.s.sendall(b"GET /events HTTP/1.1\r\nHost: x\r\n\r\n")
        self.t = threading.Thread(target=self.run, daemon=True); self.t.start()
    def run(self):
        buf = b""
        try:
            while True:
                d = self.s.recv(65536)
                if not d: break
                buf += d
                while b"\n\n" in buf:
                    chunk, buf = buf.split(b"\n\n", 1)
                    for line in chunk.split(b"\n"):
                        if line.startswith(b"data: "):
                            self.items.append((time.time(), json.loads(line[6:])))
        except OSError: pass
    def wait_for(self, n, timeout=5):
        t0 = time.time()
        while len(self.items) < n and time.time() - t0 < timeout: time.sleep(0.01)
        return self.items
    def close(self): self.s.close()

def start(engine, *extra):
    p = subprocess.Popen([BIN, "-p", str(PORT), "--engine", engine, "--ui", os.path.join(ROOT, "alarm_ui"), *extra],
                         stdout=subprocess.DEVNULL,
                         stderr=open(os.environ["ALARMD_LOG"], "a") if os.environ.get("ALARMD_LOG") else subprocess.DEVNULL)
    for _ in range(50):
        try: socket.create_connection(("127.0.0.1", PORT), timeout=0.2).close(); break
        except OSError: time.sleep(0.05)
    return p

def run_engine(engine, extra, max_late_ms):
    outfile = tempfile.mktemp()
    print(f"== engine: {engine} {' '.join(extra)}")
    srv = start(engine, "--on-fire", f'echo "$ALARM_LABEL" >> {outfile}', *extra)
    try:
        ev = Events(); time.sleep(0.1)

        t0 = time.time(); st, j = call("POST", "/api/alarms?in=0.4&label=Hello")
        check("create alarm -> 201 with id", st == 201 and "id" in j)
        items = ev.wait_for(1)
        check("alarm rings", len(items) == 1 and items[0][1]["label"] == "Hello")
        if items:
            real_late = (items[0][0] - t0 - 0.4) * 1000
            check(f"rings on time (< {max_late_ms} ms late)", -5 < real_late < max_late_ms, f"{real_late:.1f} ms")
            check("server-measured lateness is reported", 0 <= items[0][1]["late_us"] < max_late_ms * 1000, str(items[0][1]))

        ev.items.clear()
        call("POST", "/api/alarms?in=0.6&label=C"); call("POST", "/api/alarms?in=0.2&label=A"); call("POST", "/api/alarms?in=0.4&label=B")
        items = ev.wait_for(3)
        check("three alarms ring in due-time order", [i[1]["label"] for i in items] == ["A", "B", "C"], str([i[1]["label"] for i in items]))

        ev.items.clear()
        call("POST", "/api/alarms?in=3&label=Late")
        t0 = time.time(); call("POST", "/api/alarms?in=0.3&label=Early")
        items = ev.wait_for(1)
        check("alarm added AFTER a later one still rings on time (engine re-armed)",
              len(items) == 1 and items[0][1]["label"] == "Early" and items[0][0] - t0 < 0.3 + max_late_ms / 1000 + 0.05,
              f"{(items[0][0]-t0) if items else None}")
        st, j = call("GET", "/api/alarms")
        late_id = [a["id"] for a in j["alarms"] if a["label"] == "Late"]
        check("list shows the pending alarm", st == 200 and len(late_id) == 1)
        st, _ = call("POST", f"/api/cancel?id={late_id[0]}")
        check("cancel pending alarm", st == 200)
        check("cancelling again -> 404", call("POST", f"/api/cancel?id={late_id[0]}")[0] == 404)

        ev.items.clear()
        call("POST", "/api/alarms?in=0.3&label=Head"); call("POST", "/api/alarms?in=1.0&label=Second")
        _, j = call("GET", "/api/alarms"); head = [a["id"] for a in j["alarms"] if a["label"] == "Head"][0]
        t0 = time.time(); call("POST", f"/api/cancel?id={head}")
        items = ev.wait_for(1, 3)
        check("cancelling the earliest alarm: next one rings at ITS time, not early",
              len(items) == 1 and items[0][1]["label"] == "Second" and 0.9 < items[0][0] - t0 < 1.0 + max_late_ms / 1000 + 0.1,
              f"{(items[0][0]-t0) if items else None}")

        ev.items.clear()
        call("POST", "/api/alarms?in=0.2&label=%22quote%22%20%5Cback%20%C3%A9%C3%A8%20%E2%9C%93")
        items = ev.wait_for(1)
        check("labels with quotes, backslash and unicode survive", len(items) == 1 and items[0][1]["label"] == '"quote" \\back éè ✓',
              str(items[0][1]) if items else "")

        ev.items.clear()
        at = int(time.time() * 1000) + 700
        c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=10)
        for i in range(300):
            c.request("POST", f"/api/alarms?at={at}&label=burst{i}"); c.getresponse().read()
        c.close()
        items = ev.wait_for(300, 4)
        check("burst of 300 alarms due at the same instant: all 300 delivered", len(items) == 300, str(len(items)))

        for bad in ("/api/alarms", "/api/alarms?in=abc", "/api/alarms?in=-5", "/api/alarms?in=99999999999"):
            check(f"bad input rejected ({bad})", call("POST", bad)[0] == 400)
        check("unknown path -> 404", call("GET", "/nope")[0] == 404)
        check("page traversal blocked", call("GET", "/..%2fMakefile")[0] == 404 and call("GET", "/../bin/alarmd")[0] == 404)
        check("web page is served", call("GET", "/")[0] == 200 and call("GET", "/compare.html")[0] == 200)

        st, j = call("POST", "/api/bulk?n=50000&start=3600&spread=3600")
        _, a = call("GET", "/api/alarms")
        check("bulk adds 50,000 pretend alarms", st == 200 and j["added"] == 50000 and a["count"] >= 50000)
        t0 = time.time(); call("POST", "/api/alarms?in=0.3&label=WithLoad"); ev.items.clear()
        items = ev.wait_for(1)
        check("still on time with 50,000 alarms pending",
              len(items) == 1 and items[0][0] - t0 < 0.3 + max_late_ms / 1000 + 0.05, str(items[0][0] - t0 if items else None))

        time.sleep(0.3)
        _, s = call("GET", "/api/stats")
        check("stats: engine name and counters", s["engine"] == engine and s["fired"] > 300 and s["pending"] >= 50000, str(s))
        check("on-fire command ran for each real alarm (spawned processes)", s["spawned"] >= 300 and os.path.exists(outfile))
        lines = open(outfile).read().splitlines() if os.path.exists(outfile) else []
        check("on-fire command received the label", "Hello" in lines and "A" in lines, str(lines[:5]))

        ev.close()
        srv.send_signal(signal.SIGTERM)
        try: srv.wait(timeout=5); clean = srv.returncode == 0
        except subprocess.TimeoutExpired: clean = False
        check("SIGTERM -> clean exit", clean)
    finally:
        if srv.poll() is None: srv.kill()
        if os.path.exists(outfile): os.remove(outfile)

ONLY = os.environ.get("ONLY")
if not ONLY or ONLY == "naive": run_engine("naive", ["--tick-ms", "2"], 60)
if not ONLY or ONLY == "heap": run_engine("heap", [], 25)
if not ONLY or ONLY == "timerfd": run_engine("timerfd", [], 25)
if not ONLY or ONLY == "slack": run_engine("timerfd", ["--slack-ms", "5"], 30)
if not ONLY or ONLY == "mt": run_engine("timerfd", ["--threads", "4"], 25); run_engine("heap", ["--threads", "3"], 25)

# --------------------------------------------------------------------- v2 features
def start2(*extra, env=None):
    e = dict(os.environ); e.update(env or {})
    p = subprocess.Popen([BIN, "-p", str(PORT), "--ui", os.path.join(ROOT, "alarm_ui"), *extra],
                         stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=e)
    for _ in range(80):
        try: socket.create_connection(("127.0.0.1", PORT), timeout=0.2).close(); break
        except OSError: time.sleep(0.05)
    return p

def stop(p, sig=signal.SIGTERM):
    p.send_signal(sig)
    try: p.wait(timeout=5)
    except subprocess.TimeoutExpired: p.kill(); p.wait()
    if p.stdout: p.stdout.close()

def labels(j): return sorted(a["label"] for a in j["alarms"])

def run_persistence(mode):
    print(f"== persistence: durability={mode}")
    d = tempfile.mkdtemp()
    srv = start2("--data-dir", d, "--durability", mode)
    try:
        for i in range(20): check(f"[{mode}] create #{i} -> 201", call("POST", f"/api/alarms?in=3600&label=keep{i}")[0] == 201) if i < 2 else call("POST", f"/api/alarms?in=3600&label=keep{i}")
        _, j = call("GET", "/api/alarms"); gone = [a["id"] for a in j["alarms"] if a["label"] == "keep3"][0]
        check(f"[{mode}] cancel is logged", call("POST", f"/api/cancel?id={gone}")[0] == 200)
        call("POST", "/api/alarms?in=3600&every=5&label=recurring")
        if mode in ("os", "periodic"): time.sleep(0.05)           # os/periodic reply BEFORE the write: the last few ms may be lost by design
        stop(srv, signal.SIGKILL)                                   # crash: no cleanup, no flush
        srv = start2("--data-dir", d, "--durability", mode)
        st, j = call("GET", "/api/alarms")
        want = sorted([f"keep{i}" for i in range(20) if i != 3] + ["recurring"])
        check(f"[{mode}] after kill -9 every acknowledged alarm is back", labels(j) == want, f"{len(j['alarms'])} of {len(want)}")
        check(f"[{mode}] cancelled alarm stays cancelled", "keep3" not in labels(j))
        _, s = call("GET", "/api/stats")
        check(f"[{mode}] stats report recovery", s["wal"]["recovered"] == len(want), str(s["wal"]))
        # torn write: append half a record + garbage, as if power failed mid-write
        stop(srv, signal.SIGKILL)
        with open(os.path.join(d, "alarmd2.wal"), "ab") as f: f.write(b"\x40\x00\x00\x00\xde\xad\xbe\xefpartial")
        srv = start2("--data-dir", d, "--durability", mode)
        _, j = call("GET", "/api/alarms"); _, s = call("GET", "/api/stats")
        check(f"[{mode}] torn tail ignored, all alarms intact", labels(j) == want and s["wal"]["torn_bytes"] > 0, str(s["wal"]))
        # alarm that comes due while the server is down rings on restart (at-least-once)
        call("POST", "/api/alarms?in=1&label=missed")
        stop(srv)
        time.sleep(1.4)
        srv = start2("--data-dir", d, "--durability", mode)
        time.sleep(0.2); _, s = call("GET", "/api/stats"); _, j = call("GET", "/api/alarms")
        check(f"[{mode}] alarm missed during downtime rings on restart", s["fired"] >= 1 and "missed" not in labels(j), str(s["fired"]))
    finally:
        stop(srv, signal.SIGKILL)
        import shutil; shutil.rmtree(d, ignore_errors=True)

def run_compaction():
    print("== compaction")
    d = tempfile.mkdtemp()
    srv = start2("--data-dir", d, "--durability", "os", "--compact-kb", "4")
    try:
        c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=10)
        for i in range(400):
            c.request("POST", f"/api/alarms?in=3600&label=c{i}"); r = c.getresponse(); r.read()
            if i % 2: 
                c.request("POST", f"/api/cancel?id={i+1}"); c.getresponse().read()
        time.sleep(0.3); _, s = call("GET", "/api/stats")
        check("log is compacted into a snapshot when it grows", s["wal"]["compactions"] >= 1 and os.path.exists(os.path.join(d, "alarmd2.snap")), str(s["wal"]))
        _, j = call("GET", "/api/alarms"); before = j["real"]
        stop(srv, signal.SIGKILL)
        srv = start2("--data-dir", d, "--durability", "os", "--compact-kb", "4")
        _, j = call("GET", "/api/alarms")
        check("state identical after compaction + crash", before == 200 and j["real"] == 200, f"{j['real']} vs {before}")
    finally:
        stop(srv, signal.SIGKILL)
        import shutil; shutil.rmtree(d, ignore_errors=True)

def run_recurring_actions():
    print("== recurring alarms + named actions")
    out = tempfile.mktemp()
    srv = start2("--on-fire", f'echo "default:$ALARM_LABEL" >> {out}', "--action", f'say=echo "say:$ALARM_LABEL:$ALARM_ACTION" >> {out}')
    try:
        ev = Events(); time.sleep(0.1)
        st, j = call("POST", "/api/alarms?in=0.2&every=0.3&label=tick&action=say")
        check("recurring alarm created", st == 201 and abs(j["every_s"] - 0.3) < 1e-6, str(j))
        items = ev.wait_for(4, 3)
        check("recurring alarm rings repeatedly", len(items) >= 4 and all(i[1]["label"] == "tick" for i in items), str(len(items)))
        if len(items) >= 4:
            gaps = [items[k+1][1]["due_ms"] - items[k][1]["due_ms"] for k in range(3)]
            check("period is exact (no drift)", all(g == 300 for g in gaps), str(gaps))
        _, j = call("GET", "/api/alarms")
        a = [x for x in j["alarms"] if x["label"] == "tick"]
        check("recurring alarm stays in the list with fired count", len(a) == 1 and a[0]["fired"] >= 4 and a[0]["every_s"] == 0.3 and a[0]["action"] == "say", str(a))
        call("POST", f"/api/cancel?id={a[0]['id']}")
        n = len(ev.items); time.sleep(0.7)
        check("cancelled recurring alarm stops", len(ev.items) == n)
        call("POST", "/api/alarms?in=0.1&label=plain")
        time.sleep(0.5)
        lines = open(out).read().splitlines() if os.path.exists(out) else []
        check("named action ran with ALARM_ACTION", any(l.startswith("say:tick:say") for l in lines), str(lines[:4]))
        check("default action still used when none named", "default:plain" in lines, str(lines))
        check("unknown action rejected", call("POST", "/api/alarms?in=5&action=nope")[0] == 400)
        check("every too small rejected", call("POST", "/api/alarms?in=5&every=0.001")[0] == 400)
        _, cfg = call("GET", "/api/config")
        check("/api/config lists actions", cfg["actions"] == ["default", "say"] and cfg["auth"] is False, str(cfg))
        ev.close()
    finally:
        stop(srv)
        if os.path.exists(out): os.remove(out)

def req(path, method="GET", token=None, hdr=None):
    c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=5)
    h = dict(hdr or {})
    if token: h["Authorization"] = "Bearer " + token
    c.request(method, path, headers=h); r = c.getresponse(); b = r.read(); c.close()
    return r.status, b

def run_auth_metrics():
    print("== auth + metrics")
    srv = start2("--token", "s3cret")
    try:
        check("no token -> 401", req("/api/alarms")[0] == 401 and req("/api/alarms", "POST")[0] == 401)
        check("wrong token -> 401", req("/api/alarms", token="s3creX")[0] == 401 and req("/api/alarms", token="s3c")[0] == 401)
        check("right token -> 200", req("/api/alarms", token="s3cret")[0] == 200)
        check("?token= works (for EventSource)", req("/api/stats?token=s3cret")[0] == 200)
        check("/metrics and /events are protected", req("/metrics")[0] == 401 and req("/events")[0] == 401)
        check("health and the web page stay open", req("/api/health")[0] == 200 and req("/")[0] == 200)
        st, b = req("/api/health"); check("health says auth is on", json.loads(b)["auth"] is True)
        check("create with token", req("/api/alarms?in=60&label=x", "POST", token="s3cret")[0] == 201)
        st, b = req("/metrics", token="s3cret"); t = b.decode()
        check("prometheus metrics", st == 200 and "alarmd_pending 1" in t and "alarmd_lateness_seconds_count" in t and "# TYPE alarmd_fired_total counter" in t, t[:200])
    finally: stop(srv)
    p = subprocess.run([BIN, "-p", str(PORT), "--public"], capture_output=True, timeout=5)
    check("--public without --token is refused", p.returncode != 0 and b"refusing" in p.stderr)
    srv = start2("--public", env={"ALARMD_TOKEN": "envtok"})
    try: check("token can come from $ALARMD_TOKEN", req("/api/alarms")[0] == 401 and req("/api/alarms", token="envtok")[0] == 200)
    finally: stop(srv)

def run_jobs(engine):
    print(f"== job scheduler ({engine})")
    cnt = tempfile.mktemp()
    srv = start2("--engine", engine, "--max-jobs", "2",
                 "--on-fire", 'echo "hello from $ALARM_LABEL attempt $ALARM_ATTEMPT"',
                 "--action", "fail=echo oops >&2; exit 3",
                 "--action", f'flaky=echo x >> {cnt}; [ $(wc -l < {cnt}) -ge 3 ]',
                 "--action", "slow=sleep 30",
                 "--action", "nap=sleep 0.4; echo done")
    try:
        def runs():
            _, j = call("GET", "/api/runs"); return j["runs"]
        def wait(pred, t=6):
            t0 = time.time()
            while time.time() - t0 < t:
                r = runs()
                if pred(r): return r
                time.sleep(0.05)
            return runs()
        call("POST", "/api/alarms?in=0.1&label=ok1")
        r = wait(lambda r: len(r) >= 1)
        check("job ran and succeeded with captured output", r and r[0]["status"] == "ok" and "hello from ok1 attempt 1" in r[0]["output"], str(r[:1]))
        call("POST", "/api/alarms?in=0.1&label=bad&action=fail")
        r = wait(lambda r: any(x["label"] == "bad" for x in r))
        b = [x for x in r if x["label"] == "bad"]
        check("failing job: exit code and stderr captured", b and b[0]["status"] == "failed" and b[0]["code"] == 3 and "oops" in b[0]["output"], str(b[:1]))
        check("failed job without retries is not 'dead'", b and b[0]["next"] == "")
        call("POST", "/api/alarms?in=0.1&label=flap&action=flaky&retries=3&backoff=1")
        r = wait(lambda r: any(x["label"] == "flap" and x["status"] == "ok" for x in r), 8)
        f = sorted([x for x in r if x["label"] == "flap"], key=lambda x: x["run"])
        check("retries with backoff until success (fail, fail, ok)", [x["status"] for x in f] == ["failed", "failed", "ok"] and [x["attempt"] for x in f] == [1, 2, 3], str([(x["status"], x["attempt"], x["next"]) for x in f]))
        check("failed attempts say when they retry", f and f[0]["next"] == "retry" and f[0]["retry_in_s"] == 1 and f[1]["retry_in_s"] == 2, str(f[:2]))
        call("POST", "/api/alarms?in=0.1&label=doomed&action=fail&retries=1&backoff=1")
        r = wait(lambda r: any(x["label"] == "doomed" and x["next"] == "dead" for x in r), 6)
        check("retries exhausted -> dead letter", any(x["label"] == "doomed" and x["next"] == "dead" for x in r), str([x for x in r if x["label"] == "doomed"]))
        t0 = time.time(); call("POST", "/api/alarms?in=0.1&label=hang&action=slow&timeout=1")
        r = wait(lambda r: any(x["label"] == "hang" for x in r), 5)
        h = [x for x in r if x["label"] == "hang"]
        check("job exceeding its timeout is killed", h and h[0]["status"] == "timeout" and time.time() - t0 < 3.5, str(h[:1]))
        # concurrency limit: 2 at a time
        for i in range(5): call("POST", "/api/alarms?in=0.1&label=nap%d&action=nap" % i)
        peak = 0; t0 = time.time()
        while time.time() - t0 < 1.2:
            _, s = call("GET", "/api/stats"); peak = max(peak, s["jobs"]["running"]); 
            if s["jobs"]["queued"] > 0 or peak == 2: pass
            time.sleep(0.03)
        check("never more than --max-jobs run at once", peak == 2, f"peak={peak}")
        r = wait(lambda r: sum(1 for x in r if x["label"].startswith("nap")) == 5, 6)
        check("queued jobs all eventually run", sum(1 for x in r if x["label"].startswith("nap") and x["status"] == "ok") == 5)
        _, s = call("GET", "/api/stats")
        check("job counters", s["jobs"]["ok"] == 7 and s["jobs"]["timeout"] == 1 and s["jobs"]["dead"] == 1 and s["jobs"]["retried"] >= 3, str(s["jobs"]))
        st, b = req("/metrics"); check("job metrics exported", b"alarmd_jobs_finished_total{result=\"ok\"}" in b)
        # cron alarms
        st, j = call("POST", "/api/alarms?cron=*/5+*+*+*+*&label=every5")
        _, l = call("GET", "/api/alarms"); c = [a for a in l["alarms"] if a["label"] == "every5"]
        check("cron alarm created, next run is a multiple of 5 minutes", st == 201 and c and (c[0]["due_ms"] // 60000) % 5 == 0 and c[0]["cron"] == "*/5 * * * *", str(c))
        for bad in ("cron=foo", "cron=61+*+*+*+*", "cron=*+*+*+*", "cron=*+*+31+2+*", "cron=*/5+*+*+*+*&every=5", "retries=99&in=1", "timeout=0&in=1"):
            check(f"bad scheduling input rejected ({bad})", call("POST", "/api/alarms?label=x&" + bad if "in=" not in bad else "/api/alarms?label=x&" + bad)[0] == 400)
    finally:
        stop(srv)
        if os.path.exists(cnt): os.remove(cnt)

def run_cron_math():
    print("== cron expressions")
    import calendar
    env = dict(os.environ, TZ="UTC")
    def nxt(expr, after):
        o = subprocess.run([BIN, "--cron-test", expr, "--cron-after", str(after)], capture_output=True, text=True, env=env).stdout.split()
        return [int(x) for x in o]
    def ms(y, mo, d, h=0, mi=0): return calendar.timegm((y, mo, d, h, mi, 0)) * 1000
    t0 = ms(2026, 12, 5, 17, 23)                         # Saturday 2026-12-05 17:23 UTC
    check("*/15 * * * *", nxt("*/15 * * * *", t0)[:3] == [ms(2026,12,5,17,30), ms(2026,12,5,17,45), ms(2026,12,5,18,0)])
    check("30 9 * * 1-5 (weekdays 09:30) skips the weekend", nxt("30 9 * * 1-5", t0)[:2] == [ms(2026,12,7,9,30), ms(2026,12,8,9,30)])
    check("0 0 1 * * (monthly)", nxt("0 0 1 * *", t0)[:2] == [ms(2027,1,1), ms(2027,2,1)])
    check("0 12 29 2 * (leap day)", nxt("0 12 29 2 *", t0)[0] == ms(2028,2,29,12))
    check("0,30 8-10 * * * (lists + ranges)", nxt("0,30 8-10 * * *", t0)[:4] == [ms(2026,12,6,8,0), ms(2026,12,6,8,30), ms(2026,12,6,9,0), ms(2026,12,6,9,30)])
    check("day-of-month OR day-of-week when both given", nxt("0 0 13 * 5", ms(2026,12,1))[:3] == [ms(2026,12,4), ms(2026,12,11), ms(2026,12,13)])
    check("@daily / @hourly", nxt("@daily", t0)[0] == ms(2026,12,6) and nxt("@hourly", t0)[0] == ms(2026,12,5,18))
    check("7 means Sunday", nxt("0 0 * * 7", t0)[0] == ms(2026,12,6))
    check("invalid expressions rejected", all(subprocess.run([BIN, "--cron-test", e], capture_output=True, env=env).returncode != 0 for e in ("", "* * * *", "60 * * * *", "* 24 * * *", "* * 0 * *", "*/0 * * * *", "5-1 * * * *", "a b c d e")))

def run_threads():
    print("== multi-core workers (--threads 4)")
    d = tempfile.mkdtemp()
    srv = start2("--threads", "4", "--data-dir", d, "--durability", "group", "--on-fire", "true")
    try:
        _, cfg = call("GET", "/api/config"); check("config reports 4 workers", cfg["workers"] == 4)
        evs = [Events() for _ in range(12)]; time.sleep(0.2)
        _, s0 = call("GET", "/api/stats"); check("12 subscribers connected", s0["subscribers"] == 12, str(s0["subscribers"]))
        at = int(time.time() * 1000) + 800
        ths = []
        def burst(k):
            c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=10)
            for i in range(100): c.request("POST", f"/api/alarms?at={at}&label=b{k}_{i}"); c.getresponse().read()
            c.close()
        ths = [threading.Thread(target=burst, args=(k,)) for k in range(4)]
        [t.start() for t in ths]; [t.join() for t in ths]
        for e in evs: e.wait_for(400, 5)
        counts = [len(e.items) for e in evs]
        check("every subscriber (on any worker) receives all 400 alarms", all(c == 400 for c in counts), str(counts))
        check("no subscriber gets duplicates", all(len({i[1]["label"] for i in e.items}) == len(e.items) for e in evs))
        t0 = time.time()
        while time.time() - t0 < 30:
            _, st = call("GET", "/api/stats")
            if st["jobs"]["ok"] >= 400: break
            time.sleep(0.2)
        check("all 400 job processes ran to completion through the shared supervisor", st["jobs"]["ok"] == 400 and st["jobs"]["running"] == 0, str(st["jobs"]))
        late = [e.items[0][0] for e in evs if e.items]
        # state shared across workers: alarm created via one connection is cancellable via another
        ids = [call("POST", "/api/alarms?in=3600&label=shared%d" % i)[1]["id"] for i in range(30)]
        check("30 alarms created over many connections persist", call("GET", "/api/alarms")[1]["real"] == 30)
        check("cancel works across workers", all(call("POST", f"/api/cancel?id={i}")[0] == 200 for i in ids[:10]))
        for e in evs: e.close()
        stop(srv, signal.SIGKILL)
        srv = start2("--threads", "4", "--data-dir", d, "--durability", "group")
        check("recovered after kill -9 with multiple workers", call("GET", "/api/alarms")[1]["real"] == 20)
    finally:
        stop(srv, signal.SIGKILL)
        import shutil; shutil.rmtree(d, ignore_errors=True)

if not ONLY or ONLY == "v2":
    for m in ("os", "periodic", "group", "fsync"): run_persistence(m)
    run_compaction(); run_recurring_actions(); run_auth_metrics()
    run_cron_math()
    for e in ("timerfd", "heap", "naive"): run_jobs(e)
    run_threads()

print("ALL ALARMD TESTS PASSED" if not fails else f"{fails} ALARMD TEST(S) FAILED")
sys.exit(1 if fails else 0)
