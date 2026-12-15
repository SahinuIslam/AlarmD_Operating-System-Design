# AlarmD – design notes

AlarmD started as an alarm clock and grew into a small **durable job scheduler**: calendar (cron) and interval schedules, supervised job processes with retries, timeouts and back-pressure, crash safety and multi-core I/O — all in one dependency-free C file.

## Goals
1. Ring every alarm **on time** (microseconds, not tens of milliseconds).
2. Cost **nothing while idle** – no polling, no wasted wake-ups – even with 100,000+ pending alarms.
3. **Never lose an acknowledged alarm**, even on `kill -9` or power loss, without paying one `fsync` per request.
4. Be safe to expose: auth, bounded inputs, no shell injection, sanitizer-clean.

## Threads and processes
| Piece | What it is | Why |
|---|---|---|
| I/O workers (`--threads N`) | one thread each: own `epoll`, own `SO_REUSEPORT` listener, own `eventfd`, own SSE subscribers | the kernel spreads connections over the workers; connection state is never shared |
| Worker 0 (extra duties) | `timerfd` (timerfd engine), job supervisor (spawn / pidfd / pipes / deadlines) | one owner for process state = no locks around the run table |
| Timer thread (naive / heap engines only) | `nanosleep` poll / `pthread_cond_timedwait` | the two baselines; the `timerfd` engine needs **no** extra thread |
| WAL thread | group-commit writer | batches `write()`+`fdatasync()` for all requests that arrived meanwhile |
| Load generator thread (`--rate`) | synthetic alarms | reproducible benchmarks |
| Job processes | `posix_spawn` of `/bin/sh -c <action>` per run, own process group, stdout/stderr through a pipe | isolates user commands from the server; reaped through `pidfd` |

Lock order is always `F (flush) → M (alarm store) → W (log buffer)`; a comment next to the declarations repeats it.

## Timer engines
* **naive** – wake every `--tick-ms`, scan *all* alarms. Accuracy ∝ CPU burned. O(n) per tick.
* **heap** – indexed binary min-heap + id hash table; one thread sleeps in `pthread_cond_timedwait` until the earliest due time. O(log n) insert/cancel, O(1) peek.
* **timerfd** – same heap, but the kernel timer (`timerfd`, absolute time) is armed for the earliest alarm and sits in the same `epoll` set as the sockets. Optional `--slack-ms` coalesces nearby alarms into one wake-up (the idea behind the kernel's timer slack).

## Multi-core I/O
Shared state is deliberately small: the alarm store (one mutex `M`), the event ring (under `M`), the WAL buffer (`W`) and the job queue (`Q`). Everything else is per worker: epoll set, listener, `eventfd`, SSE subscriber list, parked-reply list, deferred-free list.
* **Events** – whoever fires an alarm appends it to a global ring (only while someone is subscribed) and pokes every worker's `eventfd`; each worker keeps its own cursor and pushes new entries to *its* subscribers. A worker's first subscriber starts at the current ring position, so nobody sees a replay.
* **Group commit** – a request parks on the worker that received it; the WAL thread pokes workers whose `ack_waiting` flag is set when `durable_seq` advances.
* **Signals** – SIGINT/SIGTERM are blocked in every thread but the main one (worker 0), so shutdown is deterministic.
* **Honest limit** – the store is a single mutex-protected heap, so insert-heavy workloads scale only until that lock is hot; the next step would be sharding the store by id with one `timerfd` per shard. On the 2-core sandbox used for development the benchmark is flat because the load generator and the server share the cores; run `make scale-bench` on a machine with ≥4 free cores.

## Cron and recurring alarms
After ringing, a recurring alarm is *re-inserted* with `due += period`. If the server was late, missed periods are **skipped** rather than replayed (`due += k·period`), so a long pause never causes a burst. Period is exact – no drift – because it is added to the previous *due* time, never to "now".

**Cron.** Five fields (`min hour day-of-month month day-of-week`) with lists, ranges, steps, `@daily/@hourly/@weekly/@monthly`; day-of-month and day-of-week combine with OR when both are restricted (Vixie semantics); `7` is Sunday. Evaluated in the server's local time zone. `cron_next()` walks forward but skips whole months/days/hours that cannot match, and gives up after a bounded number of steps (so `0 0 30 2 *` is rejected at creation instead of looping). It is unit-tested through `alarmd --cron-test EXPR --cron-after MS`.

## Job supervision
A ringing alarm whose action is configured becomes a *run*:
1. The firing thread appends a copy to the job queue (`Q`) and wakes worker 0.
2. Worker 0 moves it into a FIFO and starts it only while fewer than `--max-jobs` runs are active (**back-pressure**: a burst of 10,000 alarms cannot fork 10,000 processes).
3. `posix_spawn` with its own process group, `/dev/null` as stdin, stdout+stderr on a pipe; the child's `pidfd` and the pipe are added to worker 0's epoll set. Exit is therefore an ordinary epoll event – no `SIGCHLD` handler, no polling, no lost wake-ups.
4. The output pipe is drained (first 511 bytes kept), the child is reaped with `waitpid(WNOHANG)`, exit code / signal recorded in a 256-entry history (`GET /api/runs`).
5. **Timeouts**: `epoll_wait`'s timeout is the nearest run deadline; on expiry `kill(-pgid, SIGKILL)` takes the whole process tree down (a `sh -c "sleep 30"` grandchild included).
6. **Retries**: a failed or timed-out run creates a *new durable alarm* due after `backoff · 2^attempt` seconds (capped at 24 h) with `attempt+1`; so retries survive restarts and show up in the list. After the last retry the run is flagged **dead** (dead-letter) in the history and in `alarmd_jobs_dead_total`.
Runs whose epoll registrations are freed in the same epoll batch are only released after the batch (same trick as closed sockets).

## Durability: write-ahead log
Record = `[u32 len][u32 crc32][payload]`, payload = `type A|R|D, id, due (wall ms), period, action, attempt, retries, backoff, timeout, label, cron`.  (Format v2 – files are named `alarmd2.*` so an old log is never misread.)
Only **real** alarms are logged (synthetic load alarms are not).

| `--durability` | reply sent | survives `kill -9` | survives power loss |
|---|---|---|---|
| `none` | immediately | – | – |
| `os` | immediately (before the write); `write()` only | yes, except the last few µs–ms not yet written | no |
| `periodic` | immediately; `fdatasync` every `--commit-ms` | yes, except the last few ms | all but the last commit-ms |
| `group` (default with `--data-dir`) | **after** an `fdatasync` that covers it | yes | yes |
| `fsync` | after its own `fdatasync` (baseline) | yes | yes |

**Group commit.** The I/O thread appends the record, parks the connection (`T_WAIT`, removed from epoll) in a FIFO with the log sequence number it needs, and goes on serving others. The WAL thread writes everything buffered with one `write()`, one `fdatasync()`, publishes `durable_seq`, and pokes the I/O thread via `eventfd`; the I/O thread releases every parked reply with `seq ≤ durable_seq`. Under load one `fdatasync` acknowledges many requests.

**Recovery.** On start: load `alarmd2.snap`, replay `alarmd2.wal` record by record until the first short or CRC-bad record (a torn write), **truncate** the file there, continue. Replay is idempotent (so a crash between "snapshot renamed" and "log truncated" is harmless). Alarms whose time passed while the server was down ring immediately – **at-least-once** semantics: a crash after ringing but before the log write can ring again, but an alarm is never silently lost.

**Compaction.** When the log exceeds `--compact-kb`: write all live alarms to `alarmd2.snap.tmp`, `fsync`, `rename()` over `alarmd2.snap`, `fsync` the directory, truncate the log. The store is locked while the snapshot is written (it only contains real alarms; for millions of real alarms this would be done incrementally – a known limitation).

## Safety
* `--public` (listen on all interfaces) is **refused** without `--token`; `$ALARMD_TOKEN` works too (Docker).
* Token compared in constant time; accepted as `Authorization: Bearer …` or `?token=` (browsers' `EventSource` cannot set headers).
* Actions are chosen from a **server-side allow-list** (`--action name=command`); clients can only name them. Alarm labels reach the command only through the `ALARM_LABEL` environment variable – never spliced into a shell string.
* Job commands are **server-side only** (`--action`), never taken from a request; label, id, attempt reach them as environment variables.
* Fixed-size request buffers, bounded queries, 4 M alarm cap, path whitelist for static pages.
* ASan + UBSan + LeakSanitizer **and ThreadSanitizer** run the full test-suite in CI (the TSan run found – and I fixed – unsynchronised statistics counters and stop flags; it is now clean).

## Bugs found by the tooling (worth telling in an interview)
* **Heap-use-after-free (ASan):** `posix_spawn` briefly gives the child a duplicate of the client socket, so closing the fd did not remove it from epoll and stale events carried a dangling pointer. Fix: `EPOLL_CTL_DEL` before `close`, and free connections only after the whole epoll batch (`T_DEAD` list).
* **Data races (TSan):** stats counters written by the WAL/job code and read by HTTP workers, plus plain stop flags, were unsynchronised; now relaxed atomics (or under the owning lock).
* **SSE burst loss:** >256 simultaneous alarms overflowed the event ring; ring enlarged to 8192 and batch drained under one lock.
* **Nagle/delayed-ACK 40 ms stall** in the earlier web server: header and body went out as two small segments – fixed with `MSG_MORE` / `writev`.

## Known limitations
* One node; no replication. Clock changes (NTP step) shift wall-clock based alarms; the monotonic clock drives timers while running.
* Snapshot compaction blocks the store briefly.
* IPv4 only for AlarmD; the earlier web-server code has dual-stack.
* Benchmarks in this repository were taken on a 2-core container; re-run `make alarm-bench wal-bench` on your own machine and quote those numbers.
