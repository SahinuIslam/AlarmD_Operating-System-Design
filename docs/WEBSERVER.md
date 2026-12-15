# CSE 323 Project - Optimizing a Concurrent Web Server (v2: multi-process x multi-thread)

Six static-file HTTP servers in C that show how process/thread/syscall choices change performance.
**v6_hybrid is the main deliverable**: a supervised multi-process x multi-thread epoll server.
Needs Linux (use WSL2 on Windows, keep the project under `~`, not `/mnt/c`).

| Version | Model | Key syscalls / OS concepts |
|---|---|---|
| v1_fork | process per connection | `fork`, `waitpid` + SIGCHLD, copy-on-write |
| v2_thread | thread per connection | `pthread_create`, shared address space |
| v3_pool | fixed thread pool + bounded queue | mutex, condition variables |
| v4_epoll | worker threads, each with its own epoll, edge-triggered | `epoll_*`, `accept4`, `EPOLLEXCLUSIVE`, open+read per request |
| v5_optimized | v4 + switchable optimizations | `sendfile`, `writev`, `MSG_MORE`, RAM cache, `SO_REUSEPORT`, keep-alive |
| **v6_hybrid** | **master + N worker processes x M threads** | everything above + signals, shared memory, supervision, timeouts |

## How the four known limitations were addressed
| Limitation | Fix | Where |
|---|---|---|
| Idle connections never timed out (epoll versions) | Two O(1) LRU lists per thread (active: `--header-timeout`, default 5 s; idle keep-alive: `--idle-timeout`, default 10 s). Slowloris, silent and stalled connections are closed; counted in stats | `v6_hybrid.c` (`touch`, `sweep`) |
| Only GET/HEAD, IPv4, simple paths | Dual-stack IPv6+IPv4 listener (falls back to IPv4 if the host has no IPv6), percent-decoded URLs, safe `..` segment check, HTTP/1.1 **pipelining**, big files via cached fd + `sendfile` | `common.c`, `v6_hybrid.c` |
| `perf`/`strace` unavailable (WSL2, containers) | Built-in observability: per-thread counters in shared memory (syscalls by type, context switches via `getrusage(RUSAGE_THREAD)`, timeouts, requests per process), served as JSON at `GET /__stats` and printed with `--stats-interval`. `bench/syscalls_per_req.py` turns it into syscalls/request | `v6_hybrid.c`, `bench/syscalls_per_req.py` |
| Scaling depends on core count | Topology is explicit (`--procs P -t T`) and auto-picked from the CPUs you are allowed to use; `bench/scaling.sh` scans process x thread combinations and reports speedup/efficiency. **Code cannot create cores**: on < 4 cores the scaling numbers are not meaningful, and the script says so | `bench/scaling.sh` |

Also new: worker crash -> automatic respawn, `SIGHUP` reloads the file cache, `SIGTERM`/`SIGINT` drain connections and exit
cleanly, fd cache for big files (no `open`/`close` per request), O(1) hash-table cache lookup, thread-local freelist for
connection objects, `read()` probe skipped when an edge-triggered read was short.

## AlarmD - the smart alarm (easy to explain, optimization-focused)
Everybody understands an alarm clock. AlarmD is an alarm/reminder server, and the question behind it is an OS question:
**how does a program wake up exactly when the next alarm is due, without wasting CPU?** Three engines answer it differently
(same alarms, same web page, same API):

| Engine | How it waits | Plain-language picture |
|---|---|---|
| `naive` | a thread wakes every `--tick-ms` and scans ALL alarms | glancing at the clock every few milliseconds |
| `heap` | alarms kept sorted (min-heap); a thread sleeps with `pthread_cond_timedwait` until the earliest one is due | set one alarm for the next event and sleep |
| `timerfd` | same heap, but the kernel timer (`timerfd`) lives in the same `epoll` loop as the network code; optional `--slack-ms` batches nearby alarms | one OS timer, no extra thread |

```bash
make alarm-demo      # 4 servers side by side; open http://localhost:8094/compare.html  (alarm app: http://localhost:8094/)
make alarm-test      # 100+ behaviour checks on every engine
make alarm-bench     # CPU / wake-ups / lateness vs number of pending alarms -> results/alarm_*.csv and PNG graphs
```
**What the faculty sees:** a real alarm app (set an alarm, it rings with a sound and shows how many microseconds late it was), and a comparison page where
the polling servers visibly burn CPU or ring late while the sleeping servers stay near idle even with 100,000 pending alarms.

**OS concepts covered:** system calls `timerfd_create/timerfd_settime`, `epoll_*`, `eventfd`, `nanosleep`, `clock_gettime` (monotonic and per-thread CPU clocks),
`pthread_cond_timedwait`, `posix_spawn` (a separate process is started for each ringing alarm via `--on-fire "command"`), `getrusage`, signals (`SIGTERM`, `SIGCHLD`);
threads (I/O thread, timer thread, load-generator thread); processes (spawned action processes).

**Optimization levers (each measurable):** O(n) scan -> O(log n) heap; polling -> event-driven sleep; kernel timer inside the event loop (one thread fewer);
timer slack to trade a little lateness for fewer wake-ups; explicit `EPOLL_CTL_DEL` before `close()` (a spawned child can hold a duplicate of a socket, which caused a real
use-after-free that the sanitizer test found).

**Typical result (2-core sandbox, 100,000 pending alarms + 200 real-time alarms/s; run `make alarm-bench` for your own):**
polling every 1 ms uses ~27% of a core; every 10 ms ~5% but rings ~5 ms late; every 100 ms ~1% but ~50 ms late; heap and timerfd ~0.4% and ~50-100 microseconds late.
With only 1,000 pending alarms the 1 ms poller costs ~2%, so its cost grows with the number of alarms while the sleeping engines stay flat.
Timer slack of 5 ms roughly halves wake-ups but alarms ring ~4 ms late: a trade-off, not a free win.

**Limits (say them honestly):** alarms are kept in memory only (lost on restart), one I/O thread, localhost only by default (`--public` exposes it, there is no login),
the lateness percentiles come from a power-of-two histogram (approximate), at most 4,000,000 pending alarms, `--on-fire` runs a command you configure on the server.

## Unique features (what to tell the faculty) and how to show each live
Run `make features` for a guided live demo (press Enter between steps); `make demo` opens the dashboard.

| # | Unique feature | Why it matters (OS concept) | How it is shown | Evidence |
|---|---|---|---|---|
| 1 | Supervised **multi-process x multi-thread** server (master + N workers x M threads) | process vs thread trade-offs, `fork`, `waitpid`, signals, shared memory, copy-on-write | `make features` step 1 (`ps --forest`, NLWP = threads) | `make scaling`: mixed layouts (2x4, 4x2) beat 1 process x 8 threads by ~23% |
| 2 | **Fault tolerance**: crashed worker is respawned, no downtime | process isolation, SIGCHLD/`waitpid` | step 2 (`kill -9` a worker, server keeps answering) | `respawns` counter in `/__stats` |
| 3 | **Slow-client defence**: O(1) LRU timeout lists (no per-connection timers) | resource limits, DoS (slowloris) protection | step 3 (half request closed after 3 s) | `timeouts` counters |
| 4 | **Hot reload** via `SIGHUP` | signal handling, cache invalidation | step 4 | 404 -> 200 without manual restart |
| 5 | **Built-in kernel-cost counters**: syscalls and context switches per request, no `strace`/`perf` | system-call overhead, `getrusage(RUSAGE_THREAD)` | step 5 and the dashboard | ~2.1-2.6 syscalls per keep-alive request |
| 6 | **Hybrid file policy**: small files from RAM (`writev`), large files with `sendfile` and cached fds | zero-copy I/O, page cache | `make bench` on `1m.bin` | ~4x over the RAM-only v5 on 1 MB files |
| 7 | **Honest ablation study**: every optimization measured alone, including ones that did not help | experimental method in systems work | `make ablation`, dashboard results tab | keep-alive +155%, RAM cache +97%, CPU pinning -8.6% |

## Dashboard (GUI)
```bash
make demo        # starts v6 + generates varied traffic; open http://localhost:8080/dashboard.html
```
- **Live server tab:** requests/s, MB/s, active connections, syscalls per request, context switches, timeouts, respawns,
  requests per worker process and the syscall mix, all updating every second from `/__stats`.
- **Benchmark results tab:** after `make bench ablation scaling syscalls`, `make demo` copies the CSVs into `www/results/`
  and the page draws version comparison, optimization ablation, process x thread layouts and syscalls per request.
  You can also load the CSV files by hand with the file picker. Works in any browser (WSL2 forwards `localhost`).

## What to present (optimization is the main objective)
1. **Measured optimization story:** v1 fork -> v2 thread -> v3 pool -> v4 epoll -> v5 tuned -> v6 processes x threads (bench).
2. **Ablation:** each optimization added alone (sendfile, SO_REUSEPORT, keep-alive, RAM cache + writev, TCP_NODELAY, CPU pinning) with its measured gain.
3. **Kernel-level evidence:** syscalls and context switches per request, from the server's own counters.
4. **Scaling:** which process x thread layout is best and where scaling stops.
5. **Engineering extras (the "unique" part):** supervised multi-process x multi-thread design, timeouts, pipelining, live observability dashboard.
Not novel research; it is a systematic, measured optimization study of a real server design.

## Setup and run
```bash
sudo apt update && sudo apt install build-essential strace valgrind netcat-openbsd \
     python3-matplotlib python3-pandas linux-tools-generic curl
make              # builds bin/*, creates www/ test files (1 KB, 100 KB, 1 MB)
make test         # v1-v5 correctness tests
make test6        # v6 tests: timeouts, pipelining, respawn, reload, shutdown, IPv6 (skipped if host lacks it)
./bin/v6_hybrid -p 8080 --procs 2 -t 2 --stats-interval 2     # run it
curl http://127.0.0.1:8080/__stats
```
`./bin/v6_hybrid --help` lists all options.

## Benchmarks (what gets graded)
```bash
make bench       # all versions x files x concurrency, repeated      -> results/bench.csv
make ablation    # v4 -> v5, one optimization per step               -> results/ablation.csv
make scaling     # v6 process x thread topology scan                 -> results/scaling.csv
make syscalls    # syscalls + context switches per request (v6)      -> results/syscalls.csv
make report      # summary tables + PNG graphs in results/
```
Tunables: `DUR=10 RUNS=5 CONCS="1 10 100 500 1000" FILES="1k.html 100k.html 1m.bin" make bench`.
`bin/loadgen` is a dependency-free load generator; `wrk` works too.
For credible numbers: >= 4 cores (scripts pin server and load generator to different halves automatically),
plugged in, other apps closed, repeated runs reported as mean +/- std, hardware stated in the report.

## What was verified (in a 2-core Linux sandbox)
- All five baseline servers pass `make test`; `make test6` passes all v6 checks (IPv6 check skipped: the sandbox has no IPv6).
- v6 runs clean under AddressSanitizer + UBSan with 100 keep-alive connections, `Connection: close` traffic and 1 MB `sendfile` transfers.
- v6 uses about 2.1 syscalls per keep-alive request (1 `read` + 1 `writev` + shared `epoll_wait`) vs 3.2 without keep-alive.
- The IPv6 path and scaling beyond 2 cores are **not verified here**; test them on your machine.

## Viva notes
- Why v1 < v2 < v3: fork copies page tables; thread creation per connection is cheaper but not free; a pool removes creation but contends on one mutex.
- Why v4/v6 scale: each thread owns an epoll set and (v6) its own `SO_REUSEPORT` listener, so the kernel spreads connections with no shared accept lock.
- Why processes **and** threads in v6: processes give fault isolation (a crash only kills one worker, the master respawns it), independent address spaces/allocators, and
  per-process epoll domains; threads share the read-only file cache cheaply. The cache is built before `fork()`, so it is shared copy-on-write, not duplicated.
- Edge-triggered epoll: read/write until `EAGAIN`; a short read proves the socket is drained, so the extra probe read is skipped.
- `MSG_MORE` / `writev`: avoid header+body as two tiny packets (Nagle + delayed ACK = ~40 ms stalls on keep-alive).
- Timeouts without timers: connections are kept on a list ordered by last activity, so expiry is "check the head" - O(1) per sweep.
- Limits (state honestly): static files only, GET/HEAD only, no TLS, no range requests, symlinks inside the web root are followed,
  cache changes need `SIGHUP` (which restarts workers, dropping in-flight connections).
