# ⏰ AlarmD — a durable job scheduler in C (cron · retries · crash-safe · multi-core)

> Schedules millions of future jobs, runs them **on time (~80 µs late)**, costs **~0.7 % of a CPU while idle with 1,000,000 pending**, retries failures with back-off, and **never loses an acknowledged job — even on `kill -9`**.
> One dependency-free C file built directly on Linux system calls: `epoll`, `timerfd`, `eventfd`, `pidfd_open`, `posix_spawn`, `pipe2`, `fdatasync`, `rename`, `SO_REUSEPORT`, `pthread`.

![demo](docs/img/demo.gif)

## About this application

AlarmD is a **durable job scheduler** written in C on top of Linux system calls and threads. You give it alarms, repeating tasks or cron schedules; it runs them on time as supervised child processes, retries failures with back-off, and **never loses an acknowledged job, even if the process is killed with `kill -9`**.
The optimization at its core: instead of *polling* for due alarms, it keeps them in a min-heap and sleeps on **one kernel `timerfd`** inside the same `epoll` loop as the network, so waiting costs almost no CPU and alarms ring about 80 µs late.

## Video

▶️ [Watch the 3-minute embedded demo video](alarmd-demo.mp4)       
<img width="15" height="15" alt="image" src="https://github.com/user-attachments/assets/f6d9e918-c901-4f53-a4ab-b3d17de7e523" />
 YouTube Link: https://youtu.be/cFQLZW4VS_g

## Screenshots

- [x] **Landing page** — create an alarm in one click; engine, worker count and durability mode are shown at the top.

![Landing page](docs/img/shot-1-landing.png)

- [x] **New alarm with scheduler options** — cron, retries, back-off and timeout.

![Scheduler options](docs/img/shot-2-new-alarm-options.png)

- [x] **Jobs tab** — a job that always fails is retried with growing delays, then marked **dead**.

![Jobs tab](docs/img/shot-3-jobs-dead.png)

- [x] **Crash recovery and multi-core benchmark** — after `pkill -9 alarmd` the server replays its log (`recovered 1 alarms from 101 log records in 0.66 ms`) and the alarm still rings (89 µs after its scheduled time).

![Crash recovery](docs/img/shot-4-recovery-terminal.png)


## The problem it solves

"Run this at the right moment" sounds trivial, but doing it **precisely, cheaply, durably and safely** is not:

| Naive approach | What goes wrong | AlarmD |
|---|---|---|
| Poll every N ms | accurate ⇒ burns CPU; cheap ⇒ rings late; cost grows with the number of jobs | min-heap + **one kernel `timerfd`** armed for the earliest job: zero polling, cost independent of N |
| Keep jobs in memory | restart or crash loses everything | **write-ahead log** + snapshots, CRC-checked, torn-write recovery |
| `fsync` on every request | ~5 k requests/s | **group commit**: one `fdatasync` acknowledges many requests (4.8× faster, same guarantee) |
| `fork()` a process per job | a burst of 10 k jobs forks 10 k processes | **bounded worker slots + FIFO** back-pressure |
| `system("cmd")` and hope | no exit status, hangs forever, zombies | **`pidfd` + epoll** supervision, captured output, **deadlines** kill the whole process group |
| Retry in a loop | thundering herd, lost on restart | retries are **new durable jobs** after `backoff·2^attempt`, then a dead-letter state |
| One thread | one core | **N I/O workers** (`--threads`, `SO_REUSEPORT`) sharing one store |

![architecture](docs/img/architecture.svg)

## Features

* **Schedules** — one-shot (`in=`, `at=`), interval (`every=`, no drift, skips missed periods), **cron** (`*/15 9-17 * * 1-5`, lists/ranges/steps, `@daily`…).
* **Jobs** — named, server-side allow-listed actions (`--action backup='…'`) run as separate processes; exit code + first 511 bytes of stdout/stderr kept (`GET /api/runs`); per-job `timeout`, `retries`, `backoff`; `--max-jobs` concurrency limit; dead-letter status.
* **Durability** — five modes (`none` / `os` / `periodic` / **`group`** / `fsync`), snapshot compaction, idempotent replay, at-least-once ringing after a crash.
* **Operations** — Prometheus `/metrics`, JSON `/api/stats` (lateness histogram, WAL, jobs), token auth (refuses `--public` without a token), CLI (`tools/alarmctl`), web UI (alarms · jobs · timeline · insights, dark mode), Dockerfile, CI.
* **Verified** — 280 checks incl. `kill -9` + torn-log recovery in every durability mode, cron math against known calendars, retry/timeout/dead-letter flows on all three timer engines, multi-worker fan-out; **ASan + UBSan + LeakSanitizer and ThreadSanitizer clean**.

## Results

Measured in a **2-core Linux container** (the load generator shares those cores). Re-run on your machine with the `make` targets below and quote *your* numbers.

**Timer engines** — 1,000,000 alarms pending, ~200 ringing per second:

| engine | CPU of timer work | avg lateness | p99 lateness |
|---|---:|---:|---:|
| naive polling, 1 ms tick | 90 % | 6.1 ms | ≤ 16 ms |
| naive polling, 10 ms tick | 56 % | 11.8 ms | ≤ 33 ms |
| naive polling, 100 ms tick | 12 % | 57 ms | ≤ 131 ms |
| min-heap + condvar thread | 0.59 % | 129 µs | ≤ 512 µs |
| **`timerfd` in the epoll loop** | **0.67 %** | **83 µs** | **≤ 512 µs** |
| `timerfd` + 5 ms slack (batching) | 0.37 % | 3.8 ms | ≤ 8 ms |

**Durability** — alarm creations per second, 16 concurrent clients (`make wal-bench`):

| mode | req/s | p99 | fdatasync calls | survives |
|---|---:|---:|---:|---|
| none | 46,088 | 0.80 ms | 0 | nothing |
| os (`write` only) | 34,636 | 0.98 ms | 0 | process crash (last few ms may be lost) |
| periodic (5 ms) | 40,919 | 0.85 ms | ~680 | power loss except the last 5 ms |
| **group commit** | **22,491** | 1.59 ms | 13,937 for ~90 k requests (6.5 per sync) | **power loss, nothing acknowledged is lost** |
| fsync per request | 4,654 | 6.67 ms | 18,618 | power loss |

Same safety as `fsync` at **4.8× the throughput** *on the 2-core container, where `fsync` is slow*. On the WSL2 virtual disk `fsync` is almost free, so every mode ran at 11–15 k req/s there and group commit had nothing to batch — its benefit appears on disks where a flush really costs time. Crash recovery in the container: 100,000 alarms back in **37 ms**.

**Multi-core** (`make scale-bench`) — measured on the author's laptop (**12 logical CPUs**, WSL2; the load generator shares the CPUs):

| worker threads | GET req/s | POST req/s | p99 |
|---:|---:|---:|---:|
| 1 | 15,698 | 15,774 | 2.7 ms |
| 2 | 25,985 | 25,419 | 2.6 ms |
| 4 | 53,552 | 43,255 | 1.8–2.2 ms |
| 8 | 60,007 | 54,399 | 2.0–2.3 ms |

About **3.8× more reads and 3.4× more writes** from 1 → 8 workers, then it flattens because the load generator competes for the same CPUs. (On a 2-core container the curve is flat: a single worker already saturates both cores.)

**Crash recovery on the same laptop** (`make wal-bench`): 1,000 alarms in 3 ms, 10,000 in 9 ms, **100,000 in 121 ms — every acknowledged alarm recovered** (asserted by the benchmark).

![Jobs tab](docs/img/ui-jobs.png)

## Quick start

```bash
make                                    # builds bin/alarmd (+ the older web-server versions)
bin/alarmd --data-dir ./data --threads 2 \
   --on-fire 'echo "ringing: $ALARM_LABEL"' \
   --action backup='tar czf /tmp/backup.tgz ~/Documents && echo done' \
   --action report='curl -fsS https://example.org/hook -d "$ALARM_LABEL"'
# open http://127.0.0.1:8090

tools/alarmctl add "Tea is ready" --in 3m
tools/alarmctl add "Nightly backup" --at 02:00 --every 1d --action backup --timeout 600
tools/alarmctl add "Send report" --in 5s --action report --retries 4 --backoff 2
curl -XPOST 'localhost:8090/api/alarms?cron=*/15+9-17+*+*+1-5&label=Health+check&action=report'
tools/alarmctl list ; tools/alarmctl watch
curl localhost:8090/api/runs ; curl localhost:8090/metrics
```

Safe exposure (refuses to start otherwise): `ALARMD_TOKEN=$(openssl rand -hex 16) bin/alarmd --public --data-dir ./data`  ·  Docker: `docker build -t alarmd . && docker run -e ALARMD_TOKEN=secret -v alarm-data:/data -p 8090:8090 alarmd`

## Tests, sanitizers, benchmarks

```bash
make alarm-test     # behaviour, recurring, cron math, jobs/retries/timeouts, auth, metrics, kill -9 + torn-log recovery, workers
make alarm-asan     # whole suite under AddressSanitizer + UBSan + LeakSanitizer
make alarm-tsan     # whole suite under ThreadSanitizer (data races)
make alarm-bench    # timer-engine comparison  -> results/alarm_*.png
make wal-bench      # durability modes + recovery time -> results/wal_bench.json
make scale-bench    # 1/2/4/8 worker threads -> results/scale_bench.json
```

## HTTP API

| endpoint | |
|---|---|
| `POST /api/alarms?in=S` \| `at=EPOCH_MS` \| `cron=EXPR` &nbsp;`&label=` `&every=S` `&action=NAME` `&retries=N` `&backoff=S` `&timeout=S` | create → 201 `{id, due_ms, every_s, cron}`; the reply is sent **after** the record is durable (`group`) |
| `GET /api/alarms` · `POST /api/cancel?id=N` | soonest alarms (repeat, cron, action, retries) · cancel |
| `GET /api/runs` | last runs: status (`ok/failed/timeout`), exit code, duration, captured output, `retry`/`dead` |
| `GET /events` | Server-Sent Events: one message per ringing alarm with its measured lateness |
| `GET /api/stats` · `/metrics` · `/api/config` · `/api/health` | JSON counters + lateness histogram · Prometheus · configuration · liveness |
| `POST /api/bulk?n=N` | N synthetic alarms for load tests (never persisted or run) |

## Design

**[docs/DESIGN.md](docs/DESIGN.md)** — threads and lock order, the three timer engines, cron, job supervision, multi-core I/O, WAL format, group commit, recovery, security model, bugs found by the sanitizers, limitations.
The earlier study this grew out of (v1 fork → v6 hybrid multi-process × multi-thread web server) is in [docs/WEBSERVER.md](docs/WEBSERVER.md).

![Timeline](docs/img/ui-timeline.png)

## Repository map

```
src/alarmd.c        the scheduler (single file, ~1,800 lines, no dependencies)
alarm_ui/           web app + engine-comparison page      tools/alarmctl   CLI (Python stdlib)
bench/              tests, benchmarks, load generators    docs/            design, diagrams, screenshots
Dockerfile · .github/workflows/ci.yml · LICENSE (MIT)
```

## Honest limitations

Single node, no replication · one mutex around the alarm store limits write scaling beyond a few cores (sharding is the next step) · compaction briefly locks the store · cron uses the server's time zone and has no per-job time zone or DST catch-up · job output is capped at 511 bytes and ASCII-sanitised · IPv4 only · numbers above come from a 2-core container, not dedicated hardware · after a crash a job may run twice (at-least-once), never zero times.
