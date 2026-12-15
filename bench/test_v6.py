#!/usr/bin/env python3
"""Behavioural tests for v6_hybrid: timeouts, pipelining, IPv6, URL decoding,
supervision (respawn, SIGHUP reload, graceful SIGTERM) and stats. Run: python3 bench/test_v6.py"""
import hashlib, os, signal, socket, subprocess, sys, time, json, urllib.request

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
BIN = os.path.join(ROOT, "bin", "v6_hybrid")
PORT = 18095
fails = 0

def check(name, cond, extra=""):
    global fails
    print(("  PASS " if cond else "  FAIL ") + name + (f"  [{extra}]" if extra and not cond else ""))
    if not cond: fails += 1

def http(path, port=PORT, host="127.0.0.1", method="GET", timeout=3):
    s = socket.create_connection((host, port), timeout=timeout)
    s.sendall(f"{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".encode())
    data = b""
    while True:
        try: d = s.recv(65536)
        except socket.timeout: break
        if not d: break
        data += d
    s.close()
    head, _, body = data.partition(b"\r\n\r\n")
    code = int(head.split(b" ")[1]) if head else 0
    return code, head, body

def read_response(s, buf=b""):
    """read exactly one response from a keep-alive socket; returns (code, body, leftover)"""
    while b"\r\n\r\n" not in buf:
        d = s.recv(65536)
        if not d: return None, None, b""
        buf += d
    head, _, rest = buf.partition(b"\r\n\r\n")
    cl = int([l for l in head.split(b"\r\n") if l.lower().startswith(b"content-length:")][0].split(b":")[1])
    while len(rest) < cl:
        d = s.recv(65536)
        if not d: break
        rest += d
    return int(head.split(b" ")[1]), rest[:cl], rest[cl:]

def children(pid):
    out = subprocess.run(["pgrep", "-P", str(pid)], capture_output=True, text=True).stdout.split()
    return [int(x) for x in out]

def start(*args):
    p = subprocess.Popen([BIN, "-p", str(PORT), "-r", os.path.join(ROOT, "www"), *args],
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for _ in range(50):
        try: socket.create_connection(("127.0.0.1", PORT), timeout=0.2).close(); break
        except OSError: time.sleep(0.1)
    return p

www = os.path.join(ROOT, "www")
srv = start("--procs", "2", "-t", "2", "--idle-timeout", "2", "--header-timeout", "2")
try:
    print("== topology / basic")
    check("master has 2 worker processes", len(children(srv.pid)) == 2, str(children(srv.pid)))
    for f in ("1k.html", "100k.html", "1m.bin"):   # 1m.bin exceeds cache-max -> sendfile path
        code, _, body = http("/" + f)
        want = hashlib.sha256(open(os.path.join(www, f), "rb").read()).hexdigest()
        check(f"hash {f}", code == 200 and hashlib.sha256(body).hexdigest() == want)
    check("GET / -> index.html", http("/")[0] == 200)
    check("404", http("/nope")[0] == 404)
    check("405 POST", http("/1k.html", method="POST")[0] == 405)
    code, head, body = http("/1k.html", method="HEAD")
    check("HEAD has headers, no body", code == 200 and body == b"")

    print("== URL decoding / traversal")
    check("percent-encoded name works (/1k%2ehtml)", http("/1k%2ehtml")[0] == 200)
    check("/../Makefile -> 403", http("/../Makefile")[0] == 403)
    check("/%2e%2e/Makefile -> 403", http("/%2e%2e/Makefile")[0] == 403)
    check("/..%2fMakefile -> 403", http("/..%2fMakefile")[0] == 403)
    check("bad escape /%zz -> 400", http("/%zz")[0] == 400)
    check("NUL byte /%00 -> 400", http("/%00")[0] == 400)

    print("== IPv6")
    if socket.has_ipv6:
        try:
            code = http("/1k.html", host="::1")[0]
            check("GET over IPv6 (::1)", code == 200)
        except OSError as e:
            print(f"  SKIP IPv6 (this host has no usable IPv6: {e})")
    else:
        print("  SKIP IPv6 (not supported by python/host)")

    print("== keep-alive + pipelining")
    s = socket.create_connection(("127.0.0.1", PORT), timeout=3)
    req = b"GET /1k.html HTTP/1.1\r\nHost: x\r\n\r\n"
    s.sendall(req * 3)                                   # 3 pipelined requests in one send
    ok, left = 0, b""
    for _ in range(3):
        code, body, left = read_response(s, left)
        ok += (code == 200 and len(body) == 1031)
    check("3 pipelined requests -> 3 responses", ok == 3)
    s.sendall(req); code, body, _ = read_response(s)
    check("connection still usable (keep-alive)", code == 200)
    s.close()

    print("== timeouts (header 2s, idle 2s)")
    s = socket.create_connection(("127.0.0.1", PORT), timeout=6)
    s.sendall(b"GET /1k.html HT")                        # slowloris: never finishes
    t0 = time.time()
    try: closed = s.recv(10) == b""
    except socket.timeout: closed = False
    check("incomplete request closed by server", closed and time.time() - t0 < 5.5, f"{time.time()-t0:.1f}s")
    s.close()
    s = socket.create_connection(("127.0.0.1", PORT), timeout=8)
    s.sendall(req); read_response(s)
    t0 = time.time()
    try: closed = s.recv(10) == b""
    except socket.timeout: closed = False
    check("idle keep-alive connection closed", closed and 1.5 < time.time() - t0 < 5.5, f"{time.time()-t0:.1f}s")
    s.close()
    s = socket.create_connection(("127.0.0.1", PORT), timeout=6)   # connect, send nothing
    t0 = time.time()
    try: closed = s.recv(10) == b""
    except socket.timeout: closed = False
    check("silent connection closed", closed, f"{time.time()-t0:.1f}s")
    s.close()

    print("== slow reader (must not block other clients)")
    slow = socket.create_connection(("127.0.0.1", PORT)); slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    slow.sendall(b"GET /1m.bin HTTP/1.1\r\nHost: x\r\n\r\n")      # never reads
    t0 = time.time()
    ok = all(http("/1k.html")[0] == 200 for _ in range(20))
    check("others served while a client stalls", ok and time.time() - t0 < 2, f"{time.time()-t0:.2f}s")
    slow.close()

    print("== stats endpoint")
    st = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{PORT}/__stats", timeout=3).read())
    time.sleep(1.2)
    st = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{PORT}/__stats", timeout=3).read())
    check("stats JSON has counters", st["requests"] > 10 and st["procs"] == 2 and st["threads_per_proc"] == 2, str(st))
    check("timeouts were counted", st["timeouts"]["header"] + st["timeouts"]["idle"] >= 2, str(st["timeouts"]))

    print("== supervision")
    victim = children(srv.pid)[0]
    os.kill(victim, signal.SIGKILL)
    time.sleep(1.0)
    kids = children(srv.pid)
    check("killed worker was respawned", len(kids) == 2 and victim not in kids, str(kids))
    check("still serving after worker crash", http("/1k.html")[0] == 200)
    newf = os.path.join(www, "reload_test.html")
    open(newf, "w").write("<html>new</html>")
    try:
        check("new file is 404 before reload", http("/reload_test.html")[0] == 404)
        os.kill(srv.pid, signal.SIGHUP); time.sleep(1.2)
        check("SIGHUP reload serves the new file", http("/reload_test.html")[0] == 200)
    finally:
        os.remove(newf)
    os.kill(srv.pid, signal.SIGTERM)
    try: srv.wait(timeout=8); clean = srv.returncode == 0
    except subprocess.TimeoutExpired: clean = False
    check("SIGTERM -> clean exit code 0", clean)
    time.sleep(0.3)
    check("no worker processes left behind", not [p for p in subprocess.run(["pgrep", "-f", BIN + " -p " + str(PORT)], capture_output=True, text=True).stdout.split()])
finally:
    if srv.poll() is None:
        srv.kill()
print("ALL V6 TESTS PASSED" if not fails else f"{fails} V6 TEST(S) FAILED")
sys.exit(1 if fails else 0)
