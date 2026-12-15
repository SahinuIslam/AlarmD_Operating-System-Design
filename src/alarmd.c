/*
 * alarmd - a smart alarm / reminder server, built to study timer optimization.
 *
 * Everybody understands an alarm clock. The OS question behind it is:
 *   "how does a program wake up exactly when the next alarm is due, without wasting CPU?"
 *
 * Three interchangeable engines answer it differently (same alarms, same API):
 *
 *   naive    a thread wakes every --tick-ms and scans ALL alarms ("is it time yet?").
 *            Small tick = accurate but burns CPU; big tick = cheap but rings late.
 *   heap     alarms live in a min-heap; a thread sleeps with pthread_cond_timedwait()
 *            until the EARLIEST alarm is due (O(log n) insert, zero polling).
 *   timerfd  same heap, but the kernel timer (timerfd) is armed for the earliest alarm and
 *            lives in the same epoll loop as the network sockets: one thread, no polling,
 *            optional --slack-ms to batch alarms that are due close together (like the
 *            kernel's timer slack, saving wake-ups).
 *
 * Other OS pieces: HTTP API + Server-Sent Events on epoll, eventfd to wake the I/O thread,
 * posix_spawn()+exec of a user command when an alarm rings (separate processes),
 * getrusage()/per-thread CPU clocks for measuring the engines, signals for shutdown.
 *
 * API (default http://127.0.0.1:8090):
 *   GET  /                   alarm clock web page            GET /compare.html  engine comparison
 *   POST /api/alarms?in=SECONDS&label=TEXT      (or &at=EPOCH_MS)   -> {"id":..}
 *   GET  /api/alarms                           soonest pending alarms
 *   POST /api/cancel?id=N
 *   POST /api/bulk?n=N&start=S&spread=S        N synthetic alarms (for load tests)
 *   GET  /api/stats                            counters, CPU, wake-ups, lateness
 *   GET  /events                               Server-Sent Events: one message per ringing alarm
 */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <getopt.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <spawn.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <sys/timerfd.h>
#include <sys/uio.h>
#include <time.h>
#ifndef SYS_pidfd_open
#define SYS_pidfd_open 434
#endif
#include <unistd.h>

extern char **environ;

enum { ENG_NAIVE, ENG_HEAP, ENG_TIMERFD };
/* what an epoll registration points at (first two members of every such struct are type, fd) */
enum { T_LISTEN, T_HTTP, T_SSE, T_TFD, T_EVFD, T_WAIT, T_DEAD, T_PID, T_OUT };
#define MAXN 4000000UL
#define HBITS 20
#define RING 8192
#define MAXSUBS 512

/* ------------------------------------------------------------------ alarms */
typedef struct { uint64_t min; uint32_t hour, dom; uint16_t mon; uint8_t dow, dom_star, dow_star; } cron_t;
typedef struct jobspec {         /* only allocated for alarms that need it (cron / retries / timeout) */
    uint8_t attempt, max_retries, has_cron;
    uint32_t backoff_s, timeout_s;
    char cron[48];
    cron_t cr;
} jobspec_t;
typedef struct alarm {
    jobspec_t *job;
    uint64_t id;
    int64_t due;                 /* CLOCK_MONOTONIC ns */
    size_t idx;                  /* position in the heap */
    int syn;                     /* synthetic (load-test) alarm: no event, no action, never persisted */
    int act;                     /* index into g_act_* (named server-side action) */
    int64_t period;              /* ns; 0 = one-shot, >0 = recurring */
    uint32_t nfired;             /* times a recurring alarm has rung */
    char label[64];
    struct alarm *hnext;         /* id hash chain */
} alarm_t;

static pthread_mutex_t M = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t CV;
static alarm_t **heap; static size_t hn, hcap;
static alarm_t **htab;
static uint64_t next_id;
static int g_head_changed;

/* configuration */
static int g_engine = ENG_TIMERFD, g_port = 8090, g_public;
static int64_t g_tick_ns = 10 * 1000000LL, g_slack_ns;
static const char *g_action, *g_uidir = "alarm_ui";
static long g_preload;
static double g_rate;
static volatile sig_atomic_t g_stop;
#define ATOM(x) __atomic_load_n(&(x), __ATOMIC_RELAXED)
#define STOPPED() __atomic_load_n(&g_stop, __ATOMIC_RELAXED)

/* kernel objects and threads */
static int g_ep = -1, g_tfd = -1, g_evfd = -1;
static pthread_t g_io_thr, g_timer_thr, g_gen_thr;
static int g_have_timer_thr, g_have_gen_thr;
static int64_t g_wall_off, g_start_ns;

/* statistics (under M unless noted) */
static uint64_t st_created, st_fired, st_cancelled;
static uint64_t st_wakeups, st_spawned;                  /* atomic */
static uint64_t late_cnt, late_sum_us, late_max_us, late_hist[40];

typedef struct { uint64_t seq, id; char label[64]; int64_t due_ms, fired_ms, late_us; } ev_t;
static ev_t ring[RING];
static uint64_t ev_seq;
static int nsubs;                                       /* total SSE subscribers over all workers (atomic) */

/* One I/O worker = one thread with its own epoll set, SO_REUSEPORT listener, eventfd and SSE subscribers.
 * Worker 0 additionally owns the timerfd (timerfd engine) and supervises job processes.            */
#define MAXWORKERS 64
struct conn; struct pack;
typedef struct worker {
    int id, ep, evfd, lfd, nsub, ack_waiting;
    pthread_t thr;
    struct conn *dead_list;                              /* closed this batch; freed after it (events may still point at them) */
    struct conn *subs[MAXSUBS];
    uint64_t last_sent;                                  /* last event-ring sequence this worker has pushed to its subscribers */
    struct pack *ack_head, *ack_tail;                    /* replies parked until the WAL group commit */
    ev_t *tmp;
    struct conn *lconn, *econn;                          /* listener / eventfd registrations (live as long as the process) */
} worker_t;
static worker_t g_workers[MAXWORKERS];
static __thread worker_t *WK;
static int g_nworkers = 1;
static void poke_worker(int i) { uint64_t one = 1; if (write(g_workers[i].evfd, &one, sizeof one) < 0) {} }
static void poke_primary(void) { poke_worker(0); }
static void poke_all(void) { for (int i = 0; i < g_nworkers; i++) poke_worker(i); }

static int64_t mono_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}
static int64_t wall_ms(int64_t mono) { return (mono + g_wall_off) / 1000000LL; }
static void inc(uint64_t *p) { __atomic_fetch_add(p, 1, __ATOMIC_RELAXED); }

/* ------------------------------------------------------------------- cron */
/* 5 fields: minute hour day-of-month month day-of-week; lists (1,5), ranges (1-5), steps (*\/15, 10-50/5),
 * @hourly @daily @weekly @monthly.  Day rule like Vixie cron: if both day fields are restricted, either matches. */
static int cron_field(const char **pp, int lo, int hi, uint64_t *mask, uint8_t *star) {
    const char *p = *pp;
    size_t tl = strcspn(p, " ");
    *star = (tl == 1 && *p == '*');
    *mask = 0;
    for (;;) {
        long a, b, step = 1;
        int range = 0;
        char *e;
        if (*p == '*') { a = lo; b = hi; range = 1; p++; }
        else {
            a = strtol(p, &e, 10);
            if (e == p) return -1;
            p = e; b = a;
            if (*p == '-') { p++; b = strtol(p, &e, 10); if (e == p) return -1; p = e; range = 1; }
        }
        if (*p == '/') {
            p++; step = strtol(p, &e, 10);
            if (e == p || step < 1) return -1;
            p = e;
            if (!range) b = hi;
        }
        if (a < lo || b > hi || a > b) return -1;
        for (long v = a; v <= b; v += step) *mask |= 1ULL << v;
        if (*p == ',') { p++; continue; }
        break;
    }
    if (*p != ' ' && *p != 0) return -1;
    *pp = p;
    return 0;
}
static int cron_parse(const char *src, cron_t *c) {
    if (!strcmp(src, "@hourly")) src = "0 * * * *";
    else if (!strcmp(src, "@daily")) src = "0 0 * * *";
    else if (!strcmp(src, "@weekly")) src = "0 0 * * 0";
    else if (!strcmp(src, "@monthly")) src = "0 0 1 * *";
    const char *p = src;
    uint64_t m[5]; uint8_t st[5];
    static const int lo[5] = {0, 0, 1, 1, 0}, hi[5] = {59, 23, 31, 12, 7};
    for (int i = 0; i < 5; i++) {
        while (*p == ' ') p++;
        if (!*p || cron_field(&p, lo[i], hi[i], &m[i], &st[i]) < 0) return -1;
    }
    while (*p == ' ') p++;
    if (*p) return -1;
    if (m[4] & 128) m[4] |= 1;                       /* 7 == Sunday == 0 */
    c->min = m[0]; c->hour = (uint32_t)m[1]; c->dom = (uint32_t)m[2]; c->mon = (uint16_t)m[3]; c->dow = (uint8_t)(m[4] & 127);
    c->dom_star = st[2]; c->dow_star = st[4];
    return 0;
}
static int cron_day_ok(const cron_t *c, const struct tm *t) {
    int dm = (c->dom >> t->tm_mday) & 1, dw = (c->dow >> t->tm_wday) & 1;
    if (c->dom_star && c->dow_star) return 1;
    if (c->dom_star) return dw;
    if (c->dow_star) return dm;
    return dm || dw;
}
static time_t cron_jump(struct tm *tm, time_t t) {   /* normalise a modified struct tm; always move forward */
    tm->tm_isdst = -1;
    time_t n = mktime(tm);
    return n > t ? n : t + 60;
}
/* next matching minute strictly after `after_ms` (server local time zone), in epoch ms; -1 if none */
static int64_t cron_next(const cron_t *c, int64_t after_ms) {
    time_t t = (time_t)(after_ms / 60000 + 1) * 60;
    struct tm tm;
    for (int it = 0; it < 400000; it++) {
        localtime_r(&t, &tm);
        if (!((c->mon >> (tm.tm_mon + 1)) & 1)) { tm.tm_mon++; tm.tm_mday = 1; tm.tm_hour = tm.tm_min = tm.tm_sec = 0; t = cron_jump(&tm, t); continue; }
        if (!cron_day_ok(c, &tm)) { tm.tm_mday++; tm.tm_hour = tm.tm_min = tm.tm_sec = 0; t = cron_jump(&tm, t); continue; }
        if (!((c->hour >> tm.tm_hour) & 1)) { tm.tm_hour++; tm.tm_min = tm.tm_sec = 0; t = cron_jump(&tm, t); continue; }
        if (!((c->min >> tm.tm_min) & 1)) { t += 60; continue; }
        return (int64_t)t * 1000;
    }
    return -1;
}
static jobspec_t *job_make(unsigned attempt, unsigned retries, unsigned backoff, unsigned timeout, const char *cron) {
    int hc = cron && *cron;
    if (!attempt && !retries && !backoff && !timeout && !hc) return NULL;
    jobspec_t *j = calloc(1, sizeof *j);
    if (!j) return NULL;
    j->attempt = (uint8_t)attempt; j->max_retries = (uint8_t)retries; j->backoff_s = backoff; j->timeout_s = timeout;
    if (hc && strlen(cron) < sizeof j->cron && cron_parse(cron, &j->cr) == 0) { snprintf(j->cron, sizeof j->cron, "%s", cron); j->has_cron = 1; }
    return j;
}

/* ------------------------------------------------------------ heap + index */
static void hset(size_t i, alarm_t *a) { heap[i] = a; a->idx = i; }
static void sift_up(size_t i) {
    alarm_t *a = heap[i];
    while (i > 0) {
        size_t p = (i - 1) / 2;
        if (heap[p]->due <= a->due) break;
        hset(i, heap[p]);
        i = p;
    }
    hset(i, a);
}
static void sift_down(size_t i) {
    alarm_t *a = heap[i];
    for (;;) {
        size_t c = 2 * i + 1;
        if (c >= hn) break;
        if (c + 1 < hn && heap[c + 1]->due < heap[c]->due) c++;
        if (a->due <= heap[c]->due) break;
        hset(i, heap[c]);
        i = c;
    }
    hset(i, a);
}
static void heap_remove(size_t i) {
    alarm_t *last = heap[--hn];
    if (i == hn) return;
    hset(i, last);
    sift_down(i);
    sift_up(last->idx);
}
static inline size_t hslot(uint64_t id) { return (size_t)((id * 11400714819323198485ULL) >> (64 - HBITS)); }
static alarm_t *hash_get(uint64_t id) {
    for (alarm_t *a = htab[hslot(id)]; a; a = a->hnext) if (a->id == id) return a;
    return NULL;
}
static void hash_del(alarm_t *a) {
    alarm_t **pp = &htab[hslot(a->id)];
    while (*pp && *pp != a) pp = &(*pp)->hnext;
    if (*pp) *pp = a->hnext;
}
static int heap_push(alarm_t *a) {                  /* lock held */
    if (hn == hcap) {
        size_t nc = hcap ? hcap * 2 : 1024;
        alarm_t **nh = realloc(heap, nc * sizeof *heap);
        if (!nh) return 0;
        heap = nh; hcap = nc;
    }
    heap[hn] = a; a->idx = hn; hn++;
    sift_up(a->idx);
    if (a->idx == 0) g_head_changed = 1;
    return 1;
}
static void alarm_free(alarm_t *a) { free(a->job); free(a); }
/* lock held */
static alarm_t *store_add_full(uint64_t id, int64_t due, const char *label, int syn, int act, int64_t period, jobspec_t *job) {
    if (hn >= MAXN) return NULL;
    alarm_t *a = calloc(1, sizeof *a);
    if (!a) { free(job); return NULL; }
    a->id = id ? id : ++next_id;
    if (a->id > next_id) next_id = a->id;
    a->due = due; a->syn = syn; a->act = act; a->period = period; a->job = job;
    snprintf(a->label, sizeof a->label, "%s", label ? label : "");
    if (!heap_push(a)) { alarm_free(a); return NULL; }
    size_t s = hslot(a->id);
    a->hnext = htab[s]; htab[s] = a;
    st_created++;
    return a;
}
static alarm_t *store_add(int64_t due, const char *label, int syn) { return store_add_full(0, due, label, syn, 0, 0, NULL); }

/* ======================================================================== config */
#define MAXACT 8
static const char *g_act_name[MAXACT] = {"default"}, *g_act_cmd[MAXACT];
static int g_nact = 1;                              /* slot 0 = --on-fire */
static const char *g_token;
static int g_maxjobs = 64, g_job_timeout = 300;       /* concurrent job processes; default per-job timeout (s) */
static int g_ep0 = -1;                                /* epoll fd of the primary I/O thread (timers + jobs live there) */
static void dispatch_jobs(void);

/* ============================================================ durability (WAL)
 * Every change to a REAL alarm (add / reschedule / done / cancel) is appended to a write-ahead log:
 *     [u32 length][u32 crc32(payload)][payload]
 * so a crash can never leave a half-written record that looks valid.  Modes:
 *   none      no persistence
 *   os        write() only: survives a process crash (kill -9), not power loss
 *   periodic  + fdatasync every --commit-ms; replies do not wait (may lose <= commit-ms on power loss)
 *   group     replies WAIT for an fdatasync, but ONE fdatasync covers every request that arrived
 *             meanwhile (group commit) - full durability at a fraction of the cost
 *   fsync     one fdatasync per request, on the I/O thread (the naive baseline)
 * The log is compacted into a snapshot (tmp + fsync + rename) once it exceeds --compact-kb.
 * Fire semantics are at-least-once: a crash between ringing and the log write rings again.   */
enum { DUR_NONE, DUR_OS, DUR_PERIODIC, DUR_GROUP, DUR_FSYNC };
static const char *g_dur_name[] = {"none", "os", "periodic", "group", "fsync"};
static const char *g_datadir;
static int g_dur = DUR_NONE;
static double g_commit_ms = 5;
static long g_compact_kb = 16384;
static int g_walfd = -1, g_have_wal_thr;
static volatile int g_wal_stop;
static pthread_t g_wal_thr;
static pthread_mutex_t W = PTHREAD_MUTEX_INITIALIZER, F = PTHREAD_MUTEX_INITIALIZER;   /* order: F -> M -> W */
static pthread_cond_t WCV = PTHREAD_COND_INITIALIZER;
static char *wbuf; static size_t wn, wcap;
static uint64_t wseq_app, wseq_dur, wnrec;
static uint64_t st_wal_rec, st_wal_bytes, st_wal_sync, st_wal_maxgrp, st_compact, st_recovered, st_torn_bytes, st_wal_err;
static int64_t wal_size;
static double st_recovery_ms;

static uint32_t crc_tab[256];
static void crc_init(void) {
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t c = i;
        for (int k = 0; k < 8; k++) c = (c & 1) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
        crc_tab[i] = c;
    }
}
static uint32_t crc32_buf(const uint8_t *p, size_t n) {
    uint32_t c = ~0u;
    while (n--) c = crc_tab[(c ^ *p++) & 0xff] ^ (c >> 8);
    return ~c;
}
#define REC_FIX 37     /* type+id+due+period+act+attempt+retries+backoff+timeout+labellen; then label, 1 cron-len byte, cron */
#define REC_MAX (8 + REC_FIX + 63 + 1 + 47)
static size_t rec_encode(uint8_t *o, char type, const alarm_t *a) {
    uint8_t *p = o + 8;
    int64_t due_ms = wall_ms(a->due), per_ms = a->period / 1000000;
    const jobspec_t *j = a->job;
    uint32_t backoff = j ? j->backoff_s : 0, timeout = j ? j->timeout_s : 0;
    *p++ = (uint8_t)type;
    memcpy(p, &a->id, 8); p += 8;
    memcpy(p, &due_ms, 8); p += 8;
    memcpy(p, &per_ms, 8); p += 8;
    *p++ = (uint8_t)a->act;
    *p++ = j ? j->attempt : 0;
    *p++ = j ? j->max_retries : 0;
    memcpy(p, &backoff, 4); p += 4;
    memcpy(p, &timeout, 4); p += 4;
    size_t ll = strnlen(a->label, 63);
    *p++ = (uint8_t)ll;
    if (ll) { memcpy(p, a->label, ll); p += ll; }
    size_t cl = (j && j->has_cron) ? strnlen(j->cron, 47) : 0;
    *p++ = (uint8_t)cl;
    if (cl) { memcpy(p, j->cron, cl); p += cl; }
    uint32_t len = (uint32_t)(p - (o + 8)), crc = crc32_buf(o + 8, len);
    memcpy(o, &len, 4); memcpy(o + 4, &crc, 4);
    return (size_t)(p - o);
}
static void wal_put(char type, const alarm_t *a) {
    if (g_walfd < 0) return;
    uint8_t r[REC_MAX];
    size_t n = rec_encode(r, type, a);
    pthread_mutex_lock(&W);
    if (wn + n > wcap) {
        size_t nc = wcap ? wcap * 2 : 65536;
        while (nc < wn + n) nc *= 2;
        char *nb = realloc(wbuf, nc);
        if (!nb) { pthread_mutex_unlock(&W); inc(&st_wal_err); return; }
        wbuf = nb; wcap = nc;
    }
    memcpy(wbuf + wn, r, n); wn += n; wnrec++; __atomic_fetch_add(&wseq_app, 1, __ATOMIC_RELEASE);
    pthread_cond_signal(&WCV);
    pthread_mutex_unlock(&W);
}
static void wal_add(const alarm_t *a) { wal_put('A', a); }
static void wal_resched(const alarm_t *a) { wal_put('R', a); }
static void wal_del(uint64_t id) { alarm_t d; memset(&d, 0, sizeof d); d.id = id; wal_put('D', &d); }

/* Write everything buffered; optionally fdatasync.  Many records -> one write + one sync. */
static int wal_flush(int do_sync) {
    static char *spare; static size_t spare_cap;     /* protected by F */
    pthread_mutex_lock(&F);
    pthread_mutex_lock(&W);
    if (!wn) { pthread_mutex_unlock(&W); pthread_mutex_unlock(&F); return 0; }
    char *buf = wbuf; size_t n = wn, cap = wcap;
    uint64_t seq = wseq_app, nrec = wnrec;
    wbuf = spare; wcap = spare_cap; wn = 0; wnrec = 0;
    spare = buf; spare_cap = cap;
    pthread_mutex_unlock(&W);
    size_t off = 0;
    while (off < n) {
        ssize_t w = write(g_walfd, buf + off, n - off);
        if (w > 0) { off += (size_t)w; continue; }
        if (w < 0 && errno == EINTR) continue;
        inc(&st_wal_err); break;
    }
    if (do_sync) { if (fdatasync(g_walfd) < 0) inc(&st_wal_err); inc(&st_wal_sync); }
    __atomic_fetch_add(&st_wal_rec, nrec, __ATOMIC_RELAXED); __atomic_fetch_add(&st_wal_bytes, n, __ATOMIC_RELAXED);
    __atomic_fetch_add(&wal_size, (int64_t)n, __ATOMIC_RELAXED);
    if (nrec > ATOM(st_wal_maxgrp)) __atomic_store_n(&st_wal_maxgrp, nrec, __ATOMIC_RELAXED);
    __atomic_store_n(&wseq_dur, seq, __ATOMIC_RELEASE);
    pthread_mutex_unlock(&F);
    return 1;
}
static void wal_compact(void) {
    char tmp[1100], fin[1100];
    snprintf(tmp, sizeof tmp, "%s/alarmd2.snap.tmp", g_datadir);
    snprintf(fin, sizeof fin, "%s/alarmd2.snap", g_datadir);
    pthread_mutex_lock(&F);
    pthread_mutex_lock(&M);
    pthread_mutex_lock(&W);
    FILE *f = fopen(tmp, "wb");
    int ok = f != NULL;
    for (size_t i = 0; ok && i < hn; i++) {
        const alarm_t *a = heap[i];
        if (a->syn) continue;
        uint8_t r[REC_MAX];
        size_t n = rec_encode(r, 'A', a);
        if (fwrite(r, 1, n, f) != n) ok = 0;
    }
    if (f) {
        if (fflush(f) != 0 || fsync(fileno(f)) != 0) ok = 0;
        fclose(f);
    }
    if (ok && rename(tmp, fin) == 0) {
        int dfd = open(g_datadir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (dfd >= 0) { fsync(dfd); close(dfd); }
        if (ftruncate(g_walfd, 0) == 0) fdatasync(g_walfd);
        wn = 0; wnrec = 0; __atomic_store_n(&wal_size, 0, __ATOMIC_RELAXED);             /* the snapshot already contains everything buffered */
        __atomic_store_n(&wseq_dur, wseq_app, __ATOMIC_RELEASE);
        inc(&st_compact);
    } else {
        inc(&st_wal_err);
    }
    pthread_mutex_unlock(&W);
    pthread_mutex_unlock(&M);
    pthread_mutex_unlock(&F);
}
static void wal_maybe_compact(void) { if (ATOM(wal_size) > g_compact_kb * 1024L) wal_compact(); }

static void *wal_thread(void *arg) {
    (void)arg;
    while (!ATOM(g_wal_stop)) {
        if (g_dur == DUR_PERIODIC) {
            long ns = (long)(g_commit_ms * 1e6);
            struct timespec ts = {ns / 1000000000L, ns % 1000000000L};
            nanosleep(&ts, NULL);
            wal_flush(1);
        } else {
            pthread_mutex_lock(&W);
            while (!wn && !ATOM(g_wal_stop)) pthread_cond_wait(&WCV, &W);
            pthread_mutex_unlock(&W);
            wal_flush(g_dur == DUR_GROUP);
        }
        for (int i = 0; i < g_nworkers; i++)                 /* tell the workers holding replies that they are durable now */
            if (__atomic_load_n(&g_workers[i].ack_waiting, __ATOMIC_ACQUIRE)) poke_worker(i);
        wal_maybe_compact();
    }
    return NULL;
}

/* ---- recovery */
static int apply_rec(const uint8_t *p, size_t len, int64_t now_mono, int64_t now_wall_ms) {
    if (len < REC_FIX + 1) return -1;
    char type = (char)p[0];
    uint64_t id; int64_t due_ms, per_ms; uint32_t backoff, timeout;
    memcpy(&id, p + 1, 8); memcpy(&due_ms, p + 9, 8); memcpy(&per_ms, p + 17, 8);
    int act = p[25];
    unsigned attempt = p[26], retries = p[27];
    memcpy(&backoff, p + 28, 4); memcpy(&timeout, p + 32, 4);
    size_t ll = p[36];
    if (ll > 63 || len < REC_FIX + ll + 1) return -1;
    size_t cl = p[REC_FIX + ll];
    if (cl > 47 || len != REC_FIX + ll + 1 + cl) return -1;
    char label[64], cron[48];
    memcpy(label, p + REC_FIX, ll); label[ll] = 0;
    memcpy(cron, p + REC_FIX + ll + 1, cl); cron[cl] = 0;
    if (act >= g_nact) act = 0;
    int64_t due = now_mono + (due_ms - now_wall_ms) * 1000000LL;
    alarm_t *a = hash_get(id);
    if (type == 'A') {
        jobspec_t *job = job_make(attempt, retries, backoff, timeout, cron);
        if (a) {
            a->due = due; a->period = per_ms * 1000000LL; a->act = act;
            snprintf(a->label, sizeof a->label, "%s", label);
            free(a->job); a->job = job;
            sift_up(a->idx); sift_down(a->idx);
        } else store_add_full(id, due, label, 0, act, per_ms * 1000000LL, job);
    } else if (type == 'R') {
        if (a) { a->due = due; sift_up(a->idx); sift_down(a->idx); }
    } else if (type == 'D') {
        if (a) { hash_del(a); heap_remove(a->idx); alarm_free(a); }
    } else return -1;
    return 0;
}
static uint64_t replay_file(const char *path, int is_wal) {
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) return 0;
    struct stat sb;
    fstat(fd, &sb);
    size_t size = (size_t)sb.st_size, got = 0;
    uint8_t *buf = malloc(size ? size : 1);
    while (buf && got < size) {
        ssize_t r = pread(fd, buf + got, size - got, (off_t)got);
        if (r <= 0) break;
        got += (size_t)r;
    }
    close(fd);
    size = got;
    struct timespec rt;
    clock_gettime(CLOCK_REALTIME, &rt);
    int64_t now_mono = mono_ns(), now_wall = (int64_t)rt.tv_sec * 1000 + rt.tv_nsec / 1000000;
    size_t off = 0;
    uint64_t n = 0;
    while (buf && off + 8 <= size) {
        uint32_t len, crc;
        memcpy(&len, buf + off, 4); memcpy(&crc, buf + off + 4, 4);
        if (len < REC_FIX + 1 || len > REC_MAX - 8 || off + 8 + len > size) break;      /* torn tail */
        if (crc32_buf(buf + off + 8, len) != crc) break;                              /* corrupt   */
        if (apply_rec(buf + off + 8, len, now_mono, now_wall) < 0) break;
        off += 8 + len; n++;
    }
    free(buf);
    if (is_wal) {
        if (off < size) {
            st_torn_bytes += size - off;
            fprintf(stderr, "alarmd: WAL had %zu torn/corrupt trailing bytes; truncated\n", size - off);
            if (truncate(path, (off_t)off) != 0) perror("truncate");
        }
        wal_size = (int64_t)off;
    }
    return n;
}
static void wal_start(void) {
    crc_init();
    if (mkdir(g_datadir, 0700) < 0 && errno != EEXIST) { perror("data-dir"); exit(1); }
    char snap[1100], wal[1100];
    snprintf(snap, sizeof snap, "%s/alarmd2.snap", g_datadir);
    snprintf(wal, sizeof wal, "%s/alarmd2.wal", g_datadir);
    int64_t t0 = mono_ns();
    uint64_t n = replay_file(snap, 0) + replay_file(wal, 1);
    st_recovered = hn;
    st_created = 0; g_head_changed = 0;
    g_walfd = open(wal, O_WRONLY | O_APPEND | O_CREAT | O_CLOEXEC, 0600);
    if (g_walfd < 0) { perror("open wal"); exit(1); }
    st_recovery_ms = (double)(mono_ns() - t0) / 1e6;
    printf("alarmd: durability=%s data-dir=%s  recovered %zu alarms from %llu log records in %.2f ms\n",
           g_dur_name[g_dur], g_datadir, hn, (unsigned long long)n, st_recovery_ms);
    if (g_dur != DUR_FSYNC) { pthread_create(&g_wal_thr, NULL, wal_thread, NULL); g_have_wal_thr = 1; }
}

/* ------------------------------------------------- engine wake-up plumbing */
static void rearm(void) {                           /* lock held; timerfd engine */
    struct itimerspec it;
    memset(&it, 0, sizeof it);
    if (hn) {
        int64_t t = heap[0]->due + g_slack_ns;
        if (t < 1) t = 1;
        it.it_value.tv_sec = t / 1000000000LL;
        it.it_value.tv_nsec = t % 1000000000LL;
    }
    timerfd_settime(g_tfd, TFD_TIMER_ABSTIME, &it, NULL);
}
static void kick_if_head_changed(void) {            /* lock held */
    if (!g_head_changed) return;
    g_head_changed = 0;
    if (g_engine == ENG_HEAP) pthread_cond_signal(&CV);
    else if (g_engine == ENG_TIMERFD) rearm();
}

/* -------------------------------------------------------- collecting due alarms */
typedef struct { uint64_t id; int act, syn; uint8_t attempt, max_retries; uint32_t backoff_s, timeout_s; char label[64]; } fired_t;
typedef struct { fired_t *v; size_t n, cap; } batch_t;
static void batch_push(batch_t *b, const alarm_t *a) {
    if (b->n == b->cap) {
        size_t nc = b->cap ? b->cap * 2 : 256;
        fired_t *nv = realloc(b->v, nc * sizeof *nv);
        if (!nv) return;
        b->v = nv; b->cap = nc;
    }
    fired_t *f = &b->v[b->n++];
    f->id = a->id; f->act = a->act; f->syn = a->syn;
    f->attempt = a->job ? a->job->attempt : 0; f->max_retries = a->job ? a->job->max_retries : 0;
    f->backoff_s = a->job ? a->job->backoff_s : 0; f->timeout_s = a->job ? a->job->timeout_s : 0;
    memcpy(f->label, a->label, sizeof f->label);
}
static void ring_append(const alarm_t *a, int64_t late_us, int64_t now) {
    ev_t *e = &ring[(++ev_seq) % RING];
    e->seq = ev_seq; e->id = a->id;
    snprintf(e->label, sizeof e->label, "%s", a->label);
    e->due_ms = wall_ms(a->due); e->fired_ms = wall_ms(now); e->late_us = late_us;
}
static void account(const alarm_t *a, int64_t now) {       /* lock held */
    int64_t late = now - a->due;
    uint64_t us = late > 0 ? (uint64_t)late / 1000 : 0;
    late_cnt++; late_sum_us += us;
    if (us > late_max_us) late_max_us = us;
    int b = us ? 64 - __builtin_clzll(us) : 0;
    late_hist[b > 39 ? 39 : b]++;
    st_fired++;
    if (!a->syn && __atomic_load_n(&nsubs, __ATOMIC_RELAXED)) ring_append(a, (int64_t)us, now);
}
static int cmp_due(const void *x, const void *y) {
    int64_t a = (*(alarm_t *const *)x)->due, b = (*(alarm_t *const *)y)->due;
    return a < b ? -1 : a > b;
}
/* `a` has already been taken out of the heap. One-shot alarms disappear; recurring ones come back
 * with their next due time (missed periods are skipped, not replayed). */
static void fire_alarm(alarm_t *a, int64_t now, batch_t *b) {      /* lock held */
    account(a, now);
    batch_push(b, a);
    int again = 0;
    if (a->job && a->job->has_cron) {
        int64_t nw = cron_next(&a->job->cr, wall_ms(now));
        if (nw > 0) { a->due = now + (nw - wall_ms(now)) * 1000000LL; again = 1; }
    } else if (a->period > 0) {
        int64_t d = a->due + a->period;
        if (d <= now) d += ((now - d) / a->period + 1) * a->period;
        a->due = d;
        again = 1;
    }
    if (again) {
        a->nfired++;
        if (!a->syn) wal_resched(a);
        heap_push(a);
    } else {
        hash_del(a);
        if (!a->syn) wal_del(a->id);
        alarm_free(a);
    }
}
static void collect_heap(int64_t now, batch_t *b) {         /* lock held */
    b->n = 0;
    while (hn && heap[0]->due <= now) {
        alarm_t *a = heap[0];
        heap_remove(0);
        fire_alarm(a, now, b);
    }
}
static void collect_naive(int64_t now, batch_t *b) {        /* lock held: scans EVERYTHING */
    static alarm_t **pv; static size_t pcap;                 /* only the naive timer thread calls this */
    size_t pn = 0;
    b->n = 0;
    for (size_t i = 0; i < hn; i++) {
        if (heap[i]->due > now) continue;
        if (pn == pcap) { pcap = pcap ? pcap * 2 : 256; pv = realloc(pv, pcap * sizeof *pv); }
        pv[pn++] = heap[i];
    }
    if (pn > 1) qsort(pv, pn, sizeof *pv, cmp_due);
    for (size_t i = 0; i < pn; i++) { heap_remove(pv[i]->idx); fire_alarm(pv[i], now, b); }
}
/* ======================================================================== job runs
 * A ringing alarm with an action becomes a RUN: a separate process (posix_spawn of /bin/sh -c) in its
 * own process group, with stdout+stderr captured through a pipe.  The primary I/O thread supervises:
 *   - pidfd_open() + epoll: learns about exit without SIGCHLD handlers or polling, and reaps the child
 *   - the pipe is in the same epoll set (first 511 bytes kept as the run's output)
 *   - a per-run deadline (timeout) -> kill(-pgid, SIGKILL); epoll_wait's timeout is the nearest deadline
 *   - at most --max-jobs run at once; the rest wait in a FIFO (back-pressure instead of a fork bomb)
 *   - failed / timed-out runs are retried as new durable alarms after backoff * 2^attempt seconds;
 *     after the last retry the run is marked "dead" (dead-letter) in the history                       */
enum { RS_OK, RS_FAILED, RS_TIMEOUT, RS_SPAWNERR };
static const char *rs_name[] = {"ok", "failed", "timeout", "spawn-error"};
#define HIST 256
typedef struct { uint64_t run_id, alarm_id; char label[64]; int act, status, code, retry; unsigned attempt, retry_in_s;
                 int64_t start_ms, dur_ms; char out[512]; } hist_t;
static hist_t hist[HIST];
static uint64_t hist_n, run_seq;
static pthread_mutex_t R = PTHREAD_MUTEX_INITIALIZER;            /* guards hist[] / hist_n */
static uint64_t st_run_started, st_run_ok, st_run_failed, st_run_timeout, st_run_retried, st_run_dead, st_run_dropped;
static int st_running, st_queued;

typedef struct tok { int type, fd; struct run *r; } tok_t;
typedef struct run {
    tok_t pidtok, outtok;                                  /* what the two epoll registrations point at */
    fired_t f;
    uint64_t run_id;
    pid_t pid;
    int pidfd, outfd;
    int64_t start_ns, deadline_ns;
    int killed;
    char out[512];
    size_t outn;
    struct run *next, *fnext;
} run_t;
typedef struct qjob { fired_t f; struct qjob *next; } qjob_t;
static run_t *runs_active, *runs_dead;                     /* primary I/O thread only */
static qjob_t *wait_head, *wait_tail;
static fired_t *jobq; static size_t jobq_n, jobq_cap;      /* filled by whichever thread fired the alarm */
static pthread_mutex_t Q = PTHREAD_MUTEX_INITIALIZER;

static void hist_add(const fired_t *f, int status, int code, int retry, unsigned retry_in, int64_t start_ms, int64_t dur_ms, const char *out, size_t on) {
    pthread_mutex_lock(&R);
    hist_t *h = &hist[hist_n % HIST];
    h->run_id = ++run_seq; h->alarm_id = f->id; h->act = f->act; h->status = status; h->code = code; h->retry = retry;
    h->attempt = f->attempt; h->retry_in_s = retry_in; h->start_ms = start_ms; h->dur_ms = dur_ms;
    snprintf(h->label, sizeof h->label, "%s", f->label);
    size_t k = on < sizeof h->out - 1 ? on : sizeof h->out - 1;
    for (size_t i = 0; i < k; i++) {                       /* keep the JSON valid: ASCII only */
        unsigned char ch = (unsigned char)out[i];
        h->out[i] = (ch == '\n' || ch == '\t' || (ch >= 0x20 && ch < 0x7f)) ? (char)ch : '?';
    }
    h->out[k] = 0;
    hist_n++;
    pthread_mutex_unlock(&R);
}
static int drain_out(run_t *r) {                           /* returns 1 at EOF */
    if (r->outfd < 0) return 1;
    char buf[1024];
    for (;;) {
        ssize_t n = read(r->outfd, buf, sizeof buf);
        if (n > 0) {
            size_t room = sizeof r->out - 1 - r->outn, k = (size_t)n < room ? (size_t)n : room;
            memcpy(r->out + r->outn, buf, k); r->outn += k;
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && errno == EAGAIN) return 0;
        epoll_ctl(g_ep0, EPOLL_CTL_DEL, r->outfd, NULL);   /* EOF or error */
        close(r->outfd); r->outfd = -1;
        return 1;
    }
}
static void schedule_retry(const fired_t *f, unsigned *delay_out) {
    uint64_t base = f->backoff_s ? f->backoff_s : 1, delay = base << (f->attempt < 20 ? f->attempt : 20);
    if (delay > 86400) delay = 86400;
    *delay_out = (unsigned)delay;
    pthread_mutex_lock(&M);
    jobspec_t *j = job_make((unsigned)f->attempt + 1, f->max_retries, f->backoff_s, f->timeout_s, NULL);
    alarm_t *a = store_add_full(0, mono_ns() + (int64_t)delay * 1000000000LL, f->label, 0, f->act, 0, j);
    if (a) wal_add(a);
    kick_if_head_changed();
    pthread_mutex_unlock(&M);
}
static void finish_run(run_t *r, int wstatus) {
    epoll_ctl(g_ep0, EPOLL_CTL_DEL, r->pidfd, NULL);
    close(r->pidfd);
    drain_out(r);
    if (r->outfd >= 0) { epoll_ctl(g_ep0, EPOLL_CTL_DEL, r->outfd, NULL); close(r->outfd); r->outfd = -1; }
    int status, code = 0, retry = 0;
    unsigned retry_in = 0;
    if (r->killed) { status = RS_TIMEOUT; code = 137; }
    else if (WIFEXITED(wstatus)) { code = WEXITSTATUS(wstatus); status = code ? RS_FAILED : RS_OK; }
    else { code = 128 + WTERMSIG(wstatus); status = RS_FAILED; }
    if (status == RS_OK) inc(&st_run_ok);
    else {
        if (status == RS_TIMEOUT) inc(&st_run_timeout); else inc(&st_run_failed);
        if (r->f.attempt < r->f.max_retries) { retry = 1; schedule_retry(&r->f, &retry_in); inc(&st_run_retried); }
        else if (r->f.max_retries > 0) { retry = 2; inc(&st_run_dead); }
    }
    int64_t now = mono_ns();
    hist_add(&r->f, status, code, retry, retry_in, wall_ms(r->start_ns), (now - r->start_ns) / 1000000, r->out, r->outn);
    for (run_t **pp = &runs_active; *pp; pp = &(*pp)->next) if (*pp == r) { *pp = r->next; break; }
    r->pidtok.type = r->outtok.type = T_DEAD;              /* later events of this batch are ignored */
    r->fnext = runs_dead; runs_dead = r;
    __atomic_fetch_sub(&st_running, 1, __ATOMIC_RELAXED);
}
static void free_dead_runs(void) { while (runs_dead) { run_t *n = runs_dead->fnext; free(runs_dead); runs_dead = n; } }

static void start_run(const fired_t *f) {
    const char *cmd = g_act_cmd[f->act];
    int pf[2];
    int64_t now = mono_ns();
    if (pipe2(pf, O_CLOEXEC) < 0) { hist_add(f, RS_SPAWNERR, errno, 0, 0, wall_ms(now), 0, "pipe failed", 11); return; }
    fcntl(pf[0], F_SETFL, O_NONBLOCK);
    char idv[48], lab[96], act[48], att[32];
    snprintf(idv, sizeof idv, "ALARM_ID=%llu", (unsigned long long)f->id);
    snprintf(lab, sizeof lab, "ALARM_LABEL=%s", f->label);
    snprintf(act, sizeof act, "ALARM_ACTION=%s", g_act_name[f->act]);
    snprintf(att, sizeof att, "ALARM_ATTEMPT=%u", (unsigned)f->attempt + 1);
    size_t ne = 0;
    while (environ[ne]) ne++;
    char **env = malloc((ne + 5) * sizeof *env);
    run_t *r = calloc(1, sizeof *r);
    if (!env || !r) { free(env); free(r); close(pf[0]); close(pf[1]); return; }
    memcpy(env, environ, ne * sizeof *env);
    env[ne] = idv; env[ne + 1] = lab; env[ne + 2] = act; env[ne + 3] = att; env[ne + 4] = NULL;
    char *argv[] = {"sh", "-c", (char *)cmd, NULL};
    posix_spawn_file_actions_t fa;
    posix_spawn_file_actions_init(&fa);
    posix_spawn_file_actions_addopen(&fa, 0, "/dev/null", O_RDONLY, 0);
    posix_spawn_file_actions_adddup2(&fa, pf[1], 1);
    posix_spawn_file_actions_adddup2(&fa, pf[1], 2);
    posix_spawnattr_t at;
    sigset_t sd;
    posix_spawnattr_init(&at);
    sigemptyset(&sd);
    sigaddset(&sd, SIGCHLD);
    sigaddset(&sd, SIGPIPE);
    posix_spawnattr_setsigdefault(&at, &sd);
    posix_spawnattr_setpgroup(&at, 0);                    /* own process group: a timeout kills the whole tree */
    posix_spawnattr_setflags(&at, POSIX_SPAWN_SETSIGDEF | POSIX_SPAWN_SETPGROUP);
    pid_t pid = 0;
    int rc = posix_spawn(&pid, "/bin/sh", &fa, &at, argv, env);
    posix_spawn_file_actions_destroy(&fa);
    posix_spawnattr_destroy(&at);
    free(env);
    close(pf[1]);
    int pidfd = rc == 0 ? (int)syscall(SYS_pidfd_open, pid, 0) : -1;
    if (pidfd < 0) {
        if (rc == 0) { kill(-pid, SIGKILL); waitpid(pid, NULL, 0); }
        close(pf[0]); free(r);
        hist_add(f, RS_SPAWNERR, rc ? rc : errno, 0, 0, wall_ms(now), 0, "could not start the process", 27);
        inc(&st_run_failed);
        return;
    }
    r->f = *f; r->pid = pid; r->pidfd = pidfd; r->outfd = pf[0]; r->start_ns = now;
    int to = f->timeout_s ? (int)f->timeout_s : g_job_timeout;
    r->deadline_ns = to > 0 ? now + (int64_t)to * 1000000000LL : 0;
    r->pidtok = (tok_t){T_PID, pidfd, r};
    r->outtok = (tok_t){T_OUT, pf[0], r};
    struct epoll_event e = {.events = EPOLLIN, .data.ptr = &r->pidtok};
    epoll_ctl(g_ep0, EPOLL_CTL_ADD, pidfd, &e);
    e.data.ptr = &r->outtok;
    epoll_ctl(g_ep0, EPOLL_CTL_ADD, pf[0], &e);
    r->next = runs_active; runs_active = r;
    __atomic_fetch_add(&st_running, 1, __ATOMIC_RELAXED);
    inc(&st_run_started);
    inc(&st_spawned);
}
static void pump_runs(void) {                              /* start waiting jobs while there is capacity */
    while (wait_head && __atomic_load_n(&st_running, __ATOMIC_RELAXED) < g_maxjobs) {
        qjob_t *q = wait_head;
        wait_head = q->next;
        if (!wait_head) wait_tail = NULL;
        __atomic_fetch_sub(&st_queued, 1, __ATOMIC_RELAXED);
        start_run(&q->f);
        free(q);
    }
}
static void dispatch_jobs(void) {                          /* primary I/O thread */
    pthread_mutex_lock(&Q);
    fired_t *take = jobq; size_t n = jobq_n;
    jobq = NULL; jobq_n = jobq_cap = 0;
    pthread_mutex_unlock(&Q);
    for (size_t i = 0; i < n; i++) {
        if (__atomic_load_n(&st_queued, __ATOMIC_RELAXED) >= 100000) { inc(&st_run_dropped); continue; }
        qjob_t *q = malloc(sizeof *q);
        if (!q) continue;
        q->f = take[i]; q->next = NULL;
        if (wait_tail) wait_tail->next = q; else wait_head = q;
        wait_tail = q;
        __atomic_fetch_add(&st_queued, 1, __ATOMIC_RELAXED);
    }
    free(take);
    pump_runs();
}
static int job_wait_ms(void) {                             /* epoll_wait timeout = nearest job deadline */
    int64_t best = 0;
    for (run_t *r = runs_active; r; r = r->next)
        if (r->deadline_ns && !r->killed && (!best || r->deadline_ns < best)) best = r->deadline_ns;
    if (!best) return -1;
    int64_t d = (best - mono_ns()) / 1000000 + 1;
    return d < 1 ? 1 : d > 3600000 ? 3600000 : (int)d;
}
static void check_deadlines(void) {
    int64_t now = mono_ns();
    for (run_t *r = runs_active; r; r = r->next)
        if (r->deadline_ns && !r->killed && now >= r->deadline_ns) { r->killed = 1; kill(-r->pid, SIGKILL); }
}
static void kill_all_runs(void) { for (run_t *r = runs_active; r; r = r->next) kill(-r->pid, SIGKILL); }

static void post_fire(batch_t *b) {                          /* no lock held; any thread */
    int any_event = 0, jobs = 0;
    for (size_t i = 0; i < b->n; i++) {
        const fired_t *f = &b->v[i];
        if (f->syn) continue;
        any_event = 1;
        if (!g_act_cmd[f->act]) continue;
        pthread_mutex_lock(&Q);
        if (jobq_n == jobq_cap) {
            size_t nc = jobq_cap ? jobq_cap * 2 : 64;
            fired_t *nj = realloc(jobq, nc * sizeof *nj);
            if (nj) { jobq = nj; jobq_cap = nc; }
        }
        if (jobq_n < jobq_cap) { jobq[jobq_n++] = *f; jobs = 1; } else inc(&st_run_dropped);
        pthread_mutex_unlock(&Q);
    }
    if (g_engine == ENG_TIMERFD) {                                 /* we ARE the primary I/O thread (worker 0) */
        if (jobs) dispatch_jobs();
        if (any_event && __atomic_load_n(&nsubs, __ATOMIC_RELAXED))
            for (int i = 1; i < g_nworkers; i++) poke_worker(i);   /* other workers push the event to their subscribers */
    }
    else {
        if (jobs) poke_primary();
        if (any_event && __atomic_load_n(&nsubs, __ATOMIC_RELAXED)) poke_all();
    }
    b->n = 0;
}

/* ----------------------------------------------------------------- engines */
static void *timer_naive(void *arg) {
    (void)arg;
    batch_t b = {0};
    struct timespec ts = {g_tick_ns / 1000000000LL, g_tick_ns % 1000000000LL};
    while (!STOPPED()) {
        nanosleep(&ts, NULL);
        inc(&st_wakeups);
        pthread_mutex_lock(&M);
        collect_naive(mono_ns(), &b);
        pthread_mutex_unlock(&M);
        post_fire(&b);
    }
    free(b.v);
    return NULL;
}
static void *timer_heap(void *arg) {
    (void)arg;
    batch_t b = {0};
    pthread_mutex_lock(&M);
    while (!STOPPED()) {
        if (hn == 0) { pthread_cond_wait(&CV, &M); inc(&st_wakeups); continue; }
        int64_t now = mono_ns(), target = heap[0]->due + g_slack_ns;
        if (target > now) {
            struct timespec ts = {target / 1000000000LL, target % 1000000000LL};
            pthread_cond_timedwait(&CV, &M, &ts);
            inc(&st_wakeups);
            continue;
        }
        collect_heap(now, &b);
        pthread_mutex_unlock(&M);
        post_fire(&b);
        pthread_mutex_lock(&M);
    }
    pthread_mutex_unlock(&M);
    free(b.v);
    return NULL;
}

/* synthetic load: --rate alarms per second, each due 0.5-2.5 s ahead */
static uint64_t xs = 88172645463325252ULL;
static uint64_t xrand(void) { xs ^= xs << 13; xs ^= xs >> 7; xs ^= xs << 17; return xs; }
static void *gen_thread(void *arg) {
    (void)arg;
    double acc = 0;
    struct timespec nxt;
    clock_gettime(CLOCK_MONOTONIC, &nxt);
    while (!STOPPED()) {
        nxt.tv_nsec += 10 * 1000000L;
        if (nxt.tv_nsec >= 1000000000L) { nxt.tv_nsec -= 1000000000L; nxt.tv_sec++; }
        clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &nxt, NULL);
        acc += g_rate / 100.0;
        int k = (int)acc;
        acc -= k;
        if (!k) continue;
        pthread_mutex_lock(&M);
        int64_t now = mono_ns();
        for (int i = 0; i < k; i++)
            store_add(now + 500000000LL + (int64_t)(xrand() % 2000000000ULL), "", 1);
        kick_if_head_changed();
        pthread_mutex_unlock(&M);
    }
    return NULL;
}

/* -------------------------------------------------------------- small utils */
typedef struct { char *p; size_t n, cap; } sb_t;
static void sb_init(sb_t *s) { s->cap = 4096; s->n = 0; s->p = malloc(s->cap); s->p[0] = 0; }
static void sb_add(sb_t *s, const char *fmt, ...) {
    for (;;) {
        va_list ap;
        va_start(ap, fmt);
        int k = vsnprintf(s->p + s->n, s->cap - s->n, fmt, ap);
        va_end(ap);
        if (k < 0) return;
        if ((size_t)k < s->cap - s->n) { s->n += (size_t)k; return; }
        s->cap = s->cap * 2 + (size_t)k + 16;
        s->p = realloc(s->p, s->cap);
    }
}
static void sb_json_str(sb_t *s, const char *t) {
    sb_add(s, "\"");
    for (; *t; t++) {
        unsigned char c = (unsigned char)*t;
        if (c == '"' || c == '\\') sb_add(s, "\\%c", c);
        else if (c < 0x20) sb_add(s, "\\u%04x", c);
        else sb_add(s, "%c", c);
    }
    sb_add(s, "\"");
}
static int hexv(int c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}
static int qget(const char *q, const char *key, char *out, size_t cap) {
    size_t kl = strlen(key);
    while (q && *q) {
        const char *amp = strchr(q, '&');
        size_t seg = amp ? (size_t)(amp - q) : strlen(q);
        if (seg > kl && !strncmp(q, key, kl) && q[kl] == '=') {
            const char *v = q + kl + 1;
            size_t vl = seg - kl - 1, o = 0;
            for (size_t i = 0; i < vl && o + 1 < cap; i++) {
                if (v[i] == '+') out[o++] = ' ';
                else if (v[i] == '%' && i + 2 < vl && hexv(v[i + 1]) >= 0 && hexv(v[i + 2]) >= 0) {
                    out[o++] = (char)(hexv(v[i + 1]) * 16 + hexv(v[i + 2])); i += 2;
                } else out[o++] = v[i];
            }
            out[o] = 0;
            return 1;
        }
        q = amp ? amp + 1 : NULL;
    }
    return 0;
}

/* -------------------------------------------------------------------- HTTP */
typedef struct conn { int type; int fd; size_t len; struct conn *dnext; char in[8192]; } conn_t;
/* T_WAIT: reply held until the WAL group commit; T_PID/T_OUT: a running job's pidfd / output pipe */

static const char *code_text(int c) {
    switch (c) { case 200: return "OK"; case 201: return "Created"; case 400: return "Bad Request";
                 case 401: return "Unauthorized"; case 404: return "Not Found"; case 503: return "Service Unavailable"; default: return "Error"; }
}
static int send_all(int fd, const char *p, size_t n) {
    int tries = 0;
    while (n) {
        ssize_t w = send(fd, p, n, MSG_NOSIGNAL);
        if (w > 0) { p += w; n -= (size_t)w; continue; }
        if (w < 0 && errno == EINTR) continue;
        if (w < 0 && errno == EAGAIN) {
            struct pollfd pf = {fd, POLLOUT, 0};
            if (poll(&pf, 1, 100) <= 0 || ++tries > 30) return -1;
            continue;
        }
        return -1;
    }
    return 0;
}
static void reply(int fd, int code, const char *ctype, const char *body, size_t len) {
    char h[320];
    int hl = snprintf(h, sizeof h,
        "HTTP/1.1 %d %s\r\nContent-Type: %s\r\nContent-Length: %zu\r\nCache-Control: no-store\r\n"
        "Access-Control-Allow-Origin: *\r\nConnection: close\r\n\r\n", code, code_text(code), ctype, len);
    struct iovec iov[2] = {{h, (size_t)hl}, {(void *)body, len}};
    ssize_t w = writev(fd, iov, len ? 2 : 1);
    size_t total = (size_t)hl + len;
    if (w < 0) return;
    if ((size_t)w < total) {                               /* rare partial write */
        size_t off = (size_t)w;
        if (off < (size_t)hl) { if (send_all(fd, h + off, (size_t)hl - off) < 0) return; off = (size_t)hl; }
        send_all(fd, body + (off - (size_t)hl), total - off);
    }
}
static void jerr(int fd, int code, const char *msg) {
    char b[160];
    int n = snprintf(b, sizeof b, "{\"error\":\"%s\"}", msg);
    reply(fd, code, "application/json", b, (size_t)n);
}
static void jreply(int fd, int code, sb_t *s) { reply(fd, code, "application/json", s->p, s->n); free(s->p); }

static void serve_page(int fd, const char *target) {
    const char *name = strcmp(target, "/") ? target + 1 : "index.html";
    size_t nl = strlen(name);
    if (nl < 6 || nl > 60 || strcmp(name + nl - 5, ".html")) { jerr(fd, 404, "not found"); return; }
    for (size_t i = 0; i < nl; i++)
        if (!(isalnum((unsigned char)name[i]) || name[i] == '_' || name[i] == '-' || name[i] == '.')) { jerr(fd, 404, "not found"); return; }
    if (strstr(name, "..")) { jerr(fd, 404, "not found"); return; }
    char path[1200];
    snprintf(path, sizeof path, "%s/%s", g_uidir, name);
    FILE *f = fopen(path, "rb");
    if (!f) { jerr(fd, 404, "page not found (is --ui pointing at alarm_ui?)"); return; }
    fseek(f, 0, SEEK_END);
    long sz = ftell(f);
    fseek(f, 0, SEEK_SET);
    char *buf = malloc((size_t)sz + 1);
    size_t got = buf ? fread(buf, 1, (size_t)sz, f) : 0;
    fclose(f);
    if (buf) reply(fd, 200, "text/html; charset=utf-8", buf, got);
    free(buf);
}

static double thread_cpu_s(pthread_t t) {
    clockid_t cid;
    struct timespec ts;
    if (pthread_getcpuclockid(t, &cid) != 0 || clock_gettime(cid, &ts) != 0) return 0;
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}
static double pct_us(double p) {                         /* from log2 histogram, upper bound */
    if (!late_cnt) return 0;
    uint64_t need = (uint64_t)((double)late_cnt * p), acc = 0;
    if (!need) need = 1;
    for (int b = 0; b < 40; b++) { acc += late_hist[b]; if (acc >= need) return b ? (double)(1ULL << b) : 0.0; }
    return 0;
}
static void stats_json(sb_t *s) {
    struct rusage ru;
    getrusage(RUSAGE_SELF, &ru);
    static const char *names[] = {"naive", "heap", "timerfd"};
    double ecpu = (g_engine == ENG_TIMERFD) ? thread_cpu_s(g_io_thr) : thread_cpu_s(g_timer_thr);
    pthread_mutex_lock(&M);
    sb_add(s, "{\"engine\":\"%s\",\"tick_ms\":%.3f,\"slack_ms\":%.3f,\"pid\":%d,\"threads\":%d,"
              "\"uptime_s\":%.2f,\"pending\":%zu,\"created\":%llu,\"fired\":%llu,\"cancelled\":%llu,"
              "\"wakeups\":%llu,\"spawned\":%llu,\"subscribers\":%d,"
              "\"engine_cpu_s\":%.4f,\"process_cpu_s\":%.4f,\"vcsw\":%ld,\"ivcsw\":%ld,\"rss_mb\":%.1f,"
              "\"lateness\":{\"count\":%llu,\"avg_us\":%.1f,\"max_us\":%llu,\"p50_us\":%.0f,\"p99_us\":%.0f},"
              "\"now_ms\":%lld,",
        names[g_engine], g_tick_ns / 1e6, g_slack_ns / 1e6, (int)getpid(),
        1 + (g_have_timer_thr ? 1 : 0) + (g_have_gen_thr ? 1 : 0),
        (double)(mono_ns() - g_start_ns) / 1e9, hn, (unsigned long long)st_created,
        (unsigned long long)st_fired, (unsigned long long)st_cancelled,
        (unsigned long long)__atomic_load_n(&st_wakeups, __ATOMIC_RELAXED),
        (unsigned long long)__atomic_load_n(&st_spawned, __ATOMIC_RELAXED),
        __atomic_load_n(&nsubs, __ATOMIC_RELAXED), ecpu,
        (double)ru.ru_utime.tv_sec + ru.ru_utime.tv_usec / 1e6 + (double)ru.ru_stime.tv_sec + ru.ru_stime.tv_usec / 1e6,
        ru.ru_nvcsw, ru.ru_nivcsw, ru.ru_maxrss / 1024.0,
        (unsigned long long)late_cnt, late_cnt ? (double)late_sum_us / (double)late_cnt : 0.0,
        (unsigned long long)late_max_us, pct_us(0.5), pct_us(0.99), (long long)wall_ms(mono_ns()));
    sb_add(s, "\"hist\":[");
    for (int i = 0; i < 24; i++) sb_add(s, "%s%llu", i ? "," : "", (unsigned long long)late_hist[i]);
    sb_add(s, "],\"durability\":\"%s\",\"wal\":{\"records\":%llu,\"bytes\":%llu,\"syncs\":%llu,\"max_group\":%llu,"
              "\"size\":%lld,\"compactions\":%llu,\"recovered\":%llu,\"recovery_ms\":%.2f,\"torn_bytes\":%llu,\"errors\":%llu}}\n",
        g_dur_name[g_dur], (unsigned long long)ATOM(st_wal_rec), (unsigned long long)ATOM(st_wal_bytes), (unsigned long long)ATOM(st_wal_sync),
        (unsigned long long)ATOM(st_wal_maxgrp), (long long)ATOM(wal_size), (unsigned long long)ATOM(st_compact), (unsigned long long)st_recovered,
        st_recovery_ms, (unsigned long long)st_torn_bytes, (unsigned long long)ATOM(st_wal_err));
    s->n -= 2;                                           /* reopen the root object: append the jobs block */
    sb_add(s, ",\"jobs\":{\"started\":%llu,\"ok\":%llu,\"failed\":%llu,\"timeout\":%llu,\"retried\":%llu,\"dead\":%llu,"
              "\"dropped\":%llu,\"running\":%d,\"queued\":%d,\"max_jobs\":%d},\"workers\":%d}\n",
        (unsigned long long)ATOM(st_run_started), (unsigned long long)ATOM(st_run_ok), (unsigned long long)ATOM(st_run_failed),
        (unsigned long long)ATOM(st_run_timeout), (unsigned long long)ATOM(st_run_retried), (unsigned long long)ATOM(st_run_dead),
        (unsigned long long)ATOM(st_run_dropped), __atomic_load_n(&st_running, __ATOMIC_RELAXED), __atomic_load_n(&st_queued, __ATOMIC_RELAXED),
        g_maxjobs, g_nworkers);
    pthread_mutex_unlock(&M);
}

static int cmp_ptr_due(const void *x, const void *y) { return cmp_due(x, y); }

static void list_json(sb_t *s) {
    /* Only real (user) alarms are listed; the pretend load-test alarms are just counted. */
    pthread_mutex_lock(&M);
    int64_t now = mono_ns();
    size_t total = hn, nreal = 0, cap = 256;
    alarm_t **tmp = malloc(cap * sizeof *tmp);
    for (size_t i = 0; tmp && i < hn; i++) {
        if (heap[i]->syn) continue;
        if (nreal == cap) { cap *= 2; alarm_t **nt = realloc(tmp, cap * sizeof *tmp); if (!nt) break; tmp = nt; }
        tmp[nreal++] = heap[i];
    }
    if (tmp) qsort(tmp, nreal, sizeof *tmp, cmp_ptr_due);
    sb_add(s, "{\"now_ms\":%lld,\"count\":%zu,\"real\":%zu,\"alarms\":[", (long long)wall_ms(now), total, nreal);
    for (size_t i = 0; tmp && i < nreal && i < 100; i++) {
        if (i) sb_add(s, ",");
        sb_add(s, "{\"id\":%llu,\"synthetic\":0,\"label\":", (unsigned long long)tmp[i]->id);
        sb_json_str(s, tmp[i]->label);
        sb_add(s, ",\"due_ms\":%lld,\"remaining_ms\":%lld,\"every_s\":%.3f,\"action\":\"%s\",\"fired\":%u,\"cron\":\"%s\",\"retries\":%u,\"attempt\":%u}",
               (long long)wall_ms(tmp[i]->due), (long long)((tmp[i]->due - now) / 1000000LL),
               (double)tmp[i]->period / 1e9, g_act_name[tmp[i]->act], tmp[i]->nfired,
               tmp[i]->job && tmp[i]->job->has_cron ? tmp[i]->job->cron : "", tmp[i]->job ? tmp[i]->job->max_retries : 0,
               tmp[i]->job ? tmp[i]->job->attempt : 0);
    }
    sb_add(s, "]}\n");
    free(tmp);
    pthread_mutex_unlock(&M);
}

static int start_sse(conn_t *c) {
    if (WK->nsub >= MAXSUBS) { jerr(c->fd, 503, "too many listeners"); return 0; }
    static const char h[] =
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-store\r\n"
        "Access-Control-Allow-Origin: *\r\nConnection: keep-alive\r\n\r\nretry: 2000\r\n\r\n";
    if (send_all(c->fd, h, sizeof h - 1) < 0) return 0;
    c->type = T_SSE;
    if (WK->nsub == 0) { pthread_mutex_lock(&M); WK->last_sent = ev_seq; pthread_mutex_unlock(&M); }   /* no replay of old events */
    WK->subs[WK->nsub++] = c;
    __atomic_fetch_add(&nsubs, 1, __ATOMIC_RELAXED);
    return 1;
}

/* ---- replies that wait for the WAL group commit */
typedef struct pack { conn_t *c; uint64_t seq; int code; char *body; size_t len; struct pack *next; } pack_t;
static void close_conn(conn_t *c);
static void flush_acks(void) {                          /* this worker's thread */
    uint64_t d = __atomic_load_n(&wseq_dur, __ATOMIC_ACQUIRE);
    while (WK->ack_head && WK->ack_head->seq <= d) {
        pack_t *k = WK->ack_head;
        WK->ack_head = k->next;
        if (!WK->ack_head) WK->ack_tail = NULL;
        if (k->c->type != T_DEAD) { reply(k->c->fd, k->code, "application/json", k->body, k->len); close_conn(k->c); }
        free(k->body); free(k);
    }
    if (!WK->ack_head) __atomic_store_n(&WK->ack_waiting, 0, __ATOMIC_RELEASE);
}
/* Send (or hold) the reply of a request that changed a real alarm. Takes ownership of s->p.
 * Returns 0 = replied (caller closes), 1 = held (connection stays open, parked). */
static int commit_reply(conn_t *c, int code, sb_t *s) {
    if (g_walfd >= 0 && g_dur == DUR_FSYNC) { wal_flush(1); wal_maybe_compact(); }
    if (g_walfd < 0 || g_dur != DUR_GROUP || __atomic_load_n(&wseq_dur, __ATOMIC_ACQUIRE) >= __atomic_load_n(&wseq_app, __ATOMIC_ACQUIRE)) {
        reply(c->fd, code, "application/json", s->p, s->n);
        free(s->p);
        return 0;
    }
    pack_t *k = calloc(1, sizeof *k);
    if (!k) { reply(c->fd, code, "application/json", s->p, s->n); free(s->p); return 0; }
    k->c = c; k->seq = __atomic_load_n(&wseq_app, __ATOMIC_ACQUIRE); k->code = code; k->body = s->p; k->len = s->n;
    __atomic_store_n(&WK->ack_waiting, 1, __ATOMIC_RELEASE);        /* before the list/durable re-check below */
    if (WK->ack_tail) WK->ack_tail->next = k; else WK->ack_head = k;
    WK->ack_tail = k;
    epoll_ctl(WK->ep, EPOLL_CTL_DEL, c->fd, NULL);                   /* parked: no more events for it */
    c->type = T_WAIT;
    flush_acks();                                                  /* maybe it is durable already */
    return 1;
}

static int authorized(const conn_t *c, const char *query) {
    if (!g_token) return 1;
    char got[200] = "";
    const char *h = strcasestr(c->in, "\r\nauthorization:");
    if (h) {
        h += 16;
        while (*h == ' ') h++;
        if (!strncasecmp(h, "bearer ", 7)) {
            h += 7;
            size_t n = strcspn(h, "\r\n");
            if (n < sizeof got) { memcpy(got, h, n); got[n] = 0; }
        }
    }
    if (!got[0]) qget(query, "token", got, sizeof got);
    size_t tl = strlen(g_token), gl = strlen(got);
    unsigned diff = (unsigned)(tl ^ gl);                              /* constant-time compare */
    for (size_t i = 0; i < tl; i++) diff |= (unsigned char)g_token[i] ^ (unsigned char)(i < gl ? got[i] : 0);
    return diff == 0;
}

static void runs_json(sb_t *s) {
    pthread_mutex_lock(&R);
    sb_add(s, "{\"total\":%llu,\"runs\":[", (unsigned long long)hist_n);
    uint64_t n = hist_n < HIST ? hist_n : HIST;
    if (n > 50) n = 50;
    for (uint64_t i = 0; i < n; i++) {
        const hist_t *h = &hist[(hist_n - 1 - i) % HIST];
        if (i) sb_add(s, ",");
        sb_add(s, "{\"run\":%llu,\"alarm\":%llu,\"label\":", (unsigned long long)h->run_id, (unsigned long long)h->alarm_id);
        sb_json_str(s, h->label);
        sb_add(s, ",\"action\":\"%s\",\"attempt\":%u,\"status\":\"%s\",\"code\":%d,\"next\":\"%s\",\"retry_in_s\":%u,\"start_ms\":%lld,\"dur_ms\":%lld,\"output\":",
               g_act_name[h->act], h->attempt + 1, rs_name[h->status], h->code, h->retry == 1 ? "retry" : h->retry == 2 ? "dead" : "",
               h->retry_in_s, (long long)h->start_ms, (long long)h->dur_ms);
        sb_json_str(s, h->out);
        sb_add(s, "}");
    }
    sb_add(s, "]}\n");
    pthread_mutex_unlock(&R);
}
static void config_json(sb_t *s) {
    sb_add(s, "{\"name\":\"alarmd\",\"version\":\"2.0\",\"engine\":\"%s\",\"durability\":\"%s\",\"persistent\":%s,"
              "\"auth\":%s,\"tick_ms\":%.3f,\"slack_ms\":%.3f,\"commit_ms\":%.2f,\"compact_kb\":%ld,\"workers\":%d,\"max_jobs\":%d,\"job_timeout_s\":%d,\"actions\":[",
           g_engine == ENG_NAIVE ? "naive" : g_engine == ENG_HEAP ? "heap" : "timerfd", g_dur_name[g_dur],
           g_walfd >= 0 ? "true" : "false", g_token ? "true" : "false", g_tick_ns / 1e6, g_slack_ns / 1e6, g_commit_ms, g_compact_kb, g_nworkers, g_maxjobs, g_job_timeout);
    for (int i = 0; i < g_nact; i++) {
        if (i) sb_add(s, ",");
        sb_json_str(s, g_act_name[i]);
    }
    sb_add(s, "]}\n");
}

static void metrics_text(sb_t *s) {
    struct rusage ru;
    getrusage(RUSAGE_SELF, &ru);
    double ecpu = (g_engine == ENG_TIMERFD) ? thread_cpu_s(g_io_thr) : thread_cpu_s(g_timer_thr);
    pthread_mutex_lock(&M);
    sb_add(s, "# HELP alarmd_pending Alarms waiting to ring (including synthetic load).\n# TYPE alarmd_pending gauge\nalarmd_pending %zu\n", hn);
    sb_add(s, "# TYPE alarmd_created_total counter\nalarmd_created_total %llu\n", (unsigned long long)st_created);
    sb_add(s, "# TYPE alarmd_fired_total counter\nalarmd_fired_total %llu\n", (unsigned long long)st_fired);
    sb_add(s, "# TYPE alarmd_cancelled_total counter\nalarmd_cancelled_total %llu\n", (unsigned long long)st_cancelled);
    sb_add(s, "# TYPE alarmd_timer_wakeups_total counter\nalarmd_timer_wakeups_total %llu\n", (unsigned long long)__atomic_load_n(&st_wakeups, __ATOMIC_RELAXED));
    sb_add(s, "# TYPE alarmd_actions_spawned_total counter\nalarmd_actions_spawned_total %llu\n", (unsigned long long)__atomic_load_n(&st_spawned, __ATOMIC_RELAXED));
    sb_add(s, "# TYPE alarmd_sse_subscribers gauge\nalarmd_sse_subscribers %d\n", __atomic_load_n(&nsubs, __ATOMIC_RELAXED));
    sb_add(s, "# TYPE alarmd_engine_cpu_seconds_total counter\nalarmd_engine_cpu_seconds_total %.4f\n", ecpu);
    sb_add(s, "# TYPE alarmd_process_cpu_seconds_total counter\nalarmd_process_cpu_seconds_total %.4f\n",
           (double)ru.ru_utime.tv_sec + ru.ru_utime.tv_usec / 1e6 + (double)ru.ru_stime.tv_sec + ru.ru_stime.tv_usec / 1e6);
    sb_add(s, "# TYPE alarmd_resident_bytes gauge\nalarmd_resident_bytes %ld\n", ru.ru_maxrss * 1024L);
    sb_add(s, "# HELP alarmd_lateness_seconds How late alarms rang (log2 microsecond buckets).\n# TYPE alarmd_lateness_seconds histogram\n");
    uint64_t acc = 0;
    int top = 0;
    for (int b = 0; b < 40; b++) if (late_hist[b]) top = b;
    for (int b = 0; b <= top; b++) {
        acc += late_hist[b];
        sb_add(s, "alarmd_lateness_seconds_bucket{le=\"%.6f\"} %llu\n", b ? (double)(1ULL << b) / 1e6 : 0.0, (unsigned long long)acc);
    }
    sb_add(s, "alarmd_lateness_seconds_bucket{le=\"+Inf\"} %llu\nalarmd_lateness_seconds_sum %.6f\nalarmd_lateness_seconds_count %llu\n",
           (unsigned long long)late_cnt, (double)late_sum_us / 1e6, (unsigned long long)late_cnt);
    sb_add(s, "# TYPE alarmd_wal_records_total counter\nalarmd_wal_records_total %llu\n", (unsigned long long)ATOM(st_wal_rec));
    sb_add(s, "# TYPE alarmd_wal_bytes_total counter\nalarmd_wal_bytes_total %llu\n", (unsigned long long)ATOM(st_wal_bytes));
    sb_add(s, "# TYPE alarmd_wal_syncs_total counter\nalarmd_wal_syncs_total %llu\n", (unsigned long long)ATOM(st_wal_sync));
    sb_add(s, "# TYPE alarmd_wal_compactions_total counter\nalarmd_wal_compactions_total %llu\n", (unsigned long long)ATOM(st_compact));
    sb_add(s, "# TYPE alarmd_wal_size_bytes gauge\nalarmd_wal_size_bytes %lld\n", (long long)ATOM(wal_size));
    sb_add(s, "# TYPE alarmd_wal_errors_total counter\nalarmd_wal_errors_total %llu\n", (unsigned long long)ATOM(st_wal_err));
    sb_add(s, "# TYPE alarmd_jobs_started_total counter\nalarmd_jobs_started_total %llu\n", (unsigned long long)ATOM(st_run_started));
    sb_add(s, "# TYPE alarmd_jobs_finished_total counter\nalarmd_jobs_finished_total{result=\"ok\"} %llu\nalarmd_jobs_finished_total{result=\"failed\"} %llu\nalarmd_jobs_finished_total{result=\"timeout\"} %llu\n",
           (unsigned long long)ATOM(st_run_ok), (unsigned long long)ATOM(st_run_failed), (unsigned long long)ATOM(st_run_timeout));
    sb_add(s, "# TYPE alarmd_jobs_retried_total counter\nalarmd_jobs_retried_total %llu\n# TYPE alarmd_jobs_dead_total counter\nalarmd_jobs_dead_total %llu\n",
           (unsigned long long)ATOM(st_run_retried), (unsigned long long)ATOM(st_run_dead));
    sb_add(s, "# TYPE alarmd_jobs_running gauge\nalarmd_jobs_running %d\n# TYPE alarmd_jobs_queued gauge\nalarmd_jobs_queued %d\n",
           __atomic_load_n(&st_running, __ATOMIC_RELAXED), __atomic_load_n(&st_queued, __ATOMIC_RELAXED));
    pthread_mutex_unlock(&M);
}

static int route(conn_t *c) {
    char method[8], target[1024];
    if (sscanf(c->in, "%7s %1023s", method, target) != 2) { jerr(c->fd, 400, "bad request"); return 0; }
    char *qm = strchr(target, '?');
    const char *query = "";
    if (qm) { *qm = 0; query = qm + 1; }
    int get = !strcmp(method, "GET"), post = !strcmp(method, "POST");
    int fd = c->fd;
    char v[160];

    int guarded = !strncmp(target, "/api/", 5) || !strcmp(target, "/events") || !strcmp(target, "/metrics");
    if (get && !strcmp(target, "/api/health")) {
        char b[96];
        int n = snprintf(b, sizeof b, "{\"ok\":true,\"auth\":%s}\n", g_token ? "true" : "false");
        reply(fd, 200, "application/json", b, (size_t)n);
        return 0;
    }
    if (guarded && !authorized(c, query)) { jerr(fd, 401, "unauthorized: send 'Authorization: Bearer TOKEN' (or ?token=TOKEN)"); return 0; }
    if (get && !strcmp(target, "/api/runs")) { sb_t s; sb_init(&s); runs_json(&s); jreply(fd, 200, &s); return 0; }
    if (get && !strcmp(target, "/api/config")) { sb_t s; sb_init(&s); config_json(&s); jreply(fd, 200, &s); return 0; }
    if (get && !strcmp(target, "/metrics")) {
        sb_t s; sb_init(&s); metrics_text(&s);
        reply(fd, 200, "text/plain; version=0.0.4; charset=utf-8", s.p, s.n);
        free(s.p);
        return 0;
    }
    if (get && !strcmp(target, "/events")) return start_sse(c);
    if (get && !strcmp(target, "/api/stats")) { sb_t s; sb_init(&s); stats_json(&s); jreply(fd, 200, &s); return 0; }
    if (get && !strcmp(target, "/api/alarms")) { sb_t s; sb_init(&s); list_json(&s); jreply(fd, 200, &s); return 0; }

    if (post && !strcmp(target, "/api/alarms")) {
        char label[64] = "Alarm";
        qget(query, "label", label, sizeof label);
        int64_t due;
        char cronv[48] = "";
        unsigned retries = 0, backoff = 0, timeout = 0;
        int has_cron = 0;
        if (qget(query, "cron", cronv, sizeof cronv) && cronv[0]) {
            cron_t cr;
            if (cron_parse(cronv, &cr) < 0) { jerr(fd, 400, "bad cron: 5 fields 'min hour day month weekday' (e.g. */5 * * * *)"); return 0; }
            int64_t now = mono_ns(), nw = cron_next(&cr, wall_ms(now));
            if (nw < 0) { jerr(fd, 400, "cron expression never fires"); return 0; }
            due = now + (nw - wall_ms(now)) * 1000000LL;
            has_cron = 1;
            if (qget(query, "every", v, sizeof v)) { jerr(fd, 400, "use either every= or cron="); return 0; }
        } else if (qget(query, "in", v, sizeof v)) {
            char *end;
            double sec = strtod(v, &end);
            if (end == v || !(sec >= 0) || sec > 31536000.0) { jerr(fd, 400, "in must be 0..31536000 seconds"); return 0; }
            due = mono_ns() + (int64_t)(sec * 1e9);
        } else if (qget(query, "at", v, sizeof v)) {
            double at_ms = atof(v);
            int64_t now = mono_ns();
            due = now + (int64_t)((at_ms - (double)wall_ms(now)) * 1e6);
            if (due < now) due = now;
        } else { jerr(fd, 400, "give in=SECONDS or at=EPOCH_MS"); return 0; }
        double every = 0;
        if (qget(query, "every", v, sizeof v)) {
            every = atof(v);
            if (!(every >= 0.1) || every > 31536000.0) { jerr(fd, 400, "every must be 0.1..31536000 seconds"); return 0; }
        }
        if (qget(query, "retries", v, sizeof v)) { retries = (unsigned)atoi(v); if (atoi(v) < 0 || retries > 10) { jerr(fd, 400, "retries must be 0..10"); return 0; } }
        if (qget(query, "backoff", v, sizeof v)) { backoff = (unsigned)atoi(v); if (backoff < 1 || backoff > 86400) { jerr(fd, 400, "backoff must be 1..86400 seconds"); return 0; } }
        if (qget(query, "timeout", v, sizeof v)) { timeout = (unsigned)atoi(v); if (timeout < 1 || timeout > 86400) { jerr(fd, 400, "timeout must be 1..86400 seconds"); return 0; } }
        int act = 0;
        if (qget(query, "action", v, sizeof v)) {
            act = -1;
            for (int i = 0; i < g_nact; i++) if (!strcmp(g_act_name[i], v)) act = i;
            if (act < 0) { jerr(fd, 400, "unknown action (see /api/config)"); return 0; }
        }
        pthread_mutex_lock(&M);
        alarm_t *a = store_add_full(0, due, label, 0, act, (int64_t)(every * 1e9), job_make(0, retries, backoff, timeout, has_cron ? cronv : NULL));
        uint64_t id = a ? a->id : 0;
        int64_t d = a ? a->due : 0;
        if (a) wal_add(a);
        kick_if_head_changed();
        pthread_mutex_unlock(&M);
        if (!a) { jerr(fd, 503, "too many alarms"); return 0; }
        sb_t s; sb_init(&s);
        sb_add(&s, "{\"id\":%llu,\"due_ms\":%lld,\"every_s\":%.3f,\"cron\":\"%s\"}\n", (unsigned long long)id, (long long)wall_ms(d), every, has_cron ? cronv : "");
        return commit_reply(c, 201, &s);
    }
    if (post && !strcmp(target, "/api/cancel")) {
        if (!qget(query, "id", v, sizeof v)) { jerr(fd, 400, "id required"); return 0; }
        uint64_t id = strtoull(v, NULL, 10);
        pthread_mutex_lock(&M);
        alarm_t *a = hash_get(id);
        int ok = 0;
        if (a) {
            int was_head = (a->idx == 0);
            if (!a->syn) wal_del(a->id);
            hash_del(a); heap_remove(a->idx); alarm_free(a);
            st_cancelled++; ok = 1;
            if (was_head) { g_head_changed = 1; kick_if_head_changed(); }
        }
        pthread_mutex_unlock(&M);
        if (!ok) { jerr(fd, 404, "no such alarm"); return 0; }
        sb_t s; sb_init(&s);
        sb_add(&s, "{\"ok\":true}\n");
        return commit_reply(c, 200, &s);
    }
    if (post && !strcmp(target, "/api/bulk")) {
        long n = qget(query, "n", v, sizeof v) ? atol(v) : 0;
        double start = qget(query, "start", v, sizeof v) ? atof(v) : 3600, spread = qget(query, "spread", v, sizeof v) ? atof(v) : 3600;
        if (n < 1 || n > 2000000 || start < 0 || spread < 0) { jerr(fd, 400, "n 1..2000000, start>=0, spread>=0"); return 0; }
        long added = 0;
        pthread_mutex_lock(&M);
        int64_t now = mono_ns();
        for (long i = 0; i < n; i++)
            if (store_add(now + (int64_t)(start * 1e9) + (int64_t)((double)(xrand() % 1000000) / 1e6 * spread * 1e9), "", 1)) added++;
        kick_if_head_changed();
        pthread_mutex_unlock(&M);
        sb_t s; sb_init(&s);
        sb_add(&s, "{\"added\":%ld}\n", added);
        jreply(fd, 200, &s);
        return 0;
    }
    if (get) { serve_page(fd, target); return 0; }
    jerr(fd, 404, "not found");
    return 0;
}

/* ------------------------------------------------------------------ SSE out */
static void sub_remove(conn_t *c) {
    for (int i = 0; i < WK->nsub; i++)
        if (WK->subs[i] == c) { WK->subs[i] = WK->subs[--WK->nsub]; __atomic_fetch_sub(&nsubs, 1, __ATOMIC_RELAXED); break; }
}
static void close_conn(conn_t *c) {
    if (c->type == T_DEAD) return;
    if (c->type == T_SSE) sub_remove(c);
    /* Explicit DEL: a child created by posix_spawn() briefly holds a duplicate of this socket,
     * and epoll registrations belong to the open file description, so close() alone would not
     * stop stale events (with a dangling pointer) from arriving. */
    epoll_ctl(WK->ep, EPOLL_CTL_DEL, c->fd, NULL);
    close(c->fd);
    c->type = T_DEAD;
    c->dnext = WK->dead_list;
    WK->dead_list = c;
}
static void free_dead(void) {
    while (WK->dead_list) { conn_t *n = WK->dead_list->dnext; free(WK->dead_list); WK->dead_list = n; }
}
static void broadcast_pending(void) {
    if (!WK->nsub) return;
    ev_t *tmp = WK->tmp;
    size_t k = 0;
    pthread_mutex_lock(&M);
    uint64_t from = WK->last_sent;
    if (ev_seq - from > RING) from = ev_seq - RING;
    for (uint64_t s = from + 1; s <= ev_seq; s++) tmp[k++] = ring[s % RING];
    WK->last_sent = ev_seq;
    pthread_mutex_unlock(&M);
    for (size_t i = 0; i < k; i++) {
        sb_t s; sb_init(&s);
        sb_add(&s, "data: {\"id\":%llu,\"label\":", (unsigned long long)tmp[i].id);
        sb_json_str(&s, tmp[i].label);
        sb_add(&s, ",\"due_ms\":%lld,\"fired_ms\":%lld,\"late_us\":%lld}\n\n", (long long)tmp[i].due_ms, (long long)tmp[i].fired_ms, (long long)tmp[i].late_us);
        for (int j = 0; j < WK->nsub;) {
            ssize_t w = send(WK->subs[j]->fd, s.p, s.n, MSG_NOSIGNAL | MSG_DONTWAIT);
            if (w < 0 && errno != EAGAIN && errno != EINTR) { close_conn(WK->subs[j]); continue; }  /* swaps in the last sub */
            j++;
        }
        free(s.p);
    }
}

/* ---------------------------------------------------------------- I/O loop */
static void io_loop(void) {
    struct epoll_event evs[64];
    batch_t b = {0};
    while (!STOPPED()) {
        int n = epoll_wait(WK->ep, evs, 64, WK->id == 0 ? job_wait_ms() : -1);
        if (n < 0) { if (errno == EINTR) continue; break; }
        if (WK->id == 0) check_deadlines();
        for (int i = 0; i < n; i++) {
            conn_t *c = evs[i].data.ptr;
            if (c->type == T_DEAD) continue;
            switch (c->type) {
            case T_LISTEN:
                for (;;) {
                    int fd = accept4(c->fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
                    if (fd < 0) break;
                    conn_t *nc = calloc(1, sizeof *nc);
                    if (!nc) { close(fd); continue; }
                    nc->type = T_HTTP; nc->fd = fd;
                    struct epoll_event e = {.events = EPOLLIN | EPOLLRDHUP, .data.ptr = nc};
                    if (epoll_ctl(WK->ep, EPOLL_CTL_ADD, fd, &e) < 0) { close(fd); free(nc); }
                }
                break;
            case T_TFD: {                                   /* kernel timer fired: ring everything due */
                uint64_t exp;
                if (read(c->fd, &exp, sizeof exp) < 0) break;
                inc(&st_wakeups);
                pthread_mutex_lock(&M);
                collect_heap(mono_ns(), &b);
                rearm();
                pthread_mutex_unlock(&M);
                post_fire(&b);                                  /* (timerfd engine: also dispatches the jobs) */
                broadcast_pending();
                break;
            }
            case T_EVFD: {
                uint64_t x;
                if (read(c->fd, &x, sizeof x) < 0) break;
                if (WK->id == 0) dispatch_jobs();
                broadcast_pending();
                flush_acks();
                break;
            }
            case T_WAIT: break;                             /* parked until its WAL group commit */
            case T_PID: {                                   /* a job process exited (pidfd became readable) */
                run_t *r = ((tok_t *)c)->r;
                int wst;
                if (waitpid(r->pid, &wst, WNOHANG) == r->pid) { finish_run(r, wst); pump_runs(); }
                break;
            }
            case T_OUT: drain_out(((tok_t *)c)->r); break;
            case T_SSE: {                                   /* subscriber went away */
                char tmp[64];
                ssize_t r = read(c->fd, tmp, sizeof tmp);
                if (r == 0 || (r < 0 && errno != EAGAIN && errno != EINTR) || (evs[i].events & (EPOLLHUP | EPOLLERR | EPOLLRDHUP)))
                    close_conn(c);
                break;
            }
            default: {                                      /* T_HTTP */
                ssize_t r = read(c->fd, c->in + c->len, sizeof c->in - 1 - c->len);
                if (r <= 0) { if (r < 0 && (errno == EAGAIN || errno == EINTR)) break; close_conn(c); break; }
                c->len += (size_t)r;
                c->in[c->len] = 0;
                if (!strstr(c->in, "\r\n\r\n")) {
                    if (c->len >= sizeof c->in - 1) { jerr(c->fd, 400, "request too large"); close_conn(c); }
                    break;
                }
                if (!route(c)) close_conn(c);                /* 1 = SSE or parked reply: stays open */
            }
            }
        }
        free_dead();
        if (WK->id == 0) free_dead_runs();
    }
    if (WK->id == 0) kill_all_runs();
    free(b.v);
}

static void on_sig(int s) { (void)s; __atomic_store_n(&g_stop, 1, __ATOMIC_RELAXED); }
static void *worker_main(void *a) { WK = a; io_loop(); return NULL; }

static int listen_socket(void) {
    int s = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0), on = 1;
    setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &on, sizeof on);
    if (g_nworkers > 1) setsockopt(s, SOL_SOCKET, SO_REUSEPORT, &on, sizeof on);   /* the kernel spreads connections over the workers */
    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(g_public ? INADDR_ANY : INADDR_LOOPBACK);
    a.sin_port = htons((unsigned short)g_port);
    if (bind(s, (struct sockaddr *)&a, sizeof a) < 0) { perror("bind"); exit(1); }
    if (listen(s, 1024) < 0) { perror("listen"); exit(1); }
    return s;
}

int main(int argc, char **argv) {
    static const struct option lo[] = {
        {"port", 1, 0, 'p'}, {"engine", 1, 0, 'e'}, {"tick-ms", 1, 0, 1000}, {"slack-ms", 1, 0, 1001},
        {"preload", 1, 0, 1002}, {"rate", 1, 0, 1003}, {"on-fire", 1, 0, 1004}, {"ui", 1, 0, 1005},
        {"public", 0, 0, 1006}, {"data-dir", 1, 0, 1007}, {"durability", 1, 0, 1008},
        {"commit-ms", 1, 0, 1009}, {"max-jobs", 1, 0, 1013}, {"threads", 1, 0, 1017}, {"job-timeout", 1, 0, 1014}, {"cron-test", 1, 0, 1015}, {"cron-after", 1, 0, 1016}, {"compact-kb", 1, 0, 1010}, {"token", 1, 0, 1011}, {"action", 1, 0, 1012},
        {"help", 0, 0, 'h'}, {0, 0, 0, 0}};
    int c, dur_given = 0;
    const char *cron_test = NULL;
    int64_t cron_after = 0;
    while ((c = getopt_long(argc, argv, "p:e:h", lo, NULL)) != -1) {
        switch (c) {
        case 'p': g_port = atoi(optarg); break;
        case 'e':
            if (!strcmp(optarg, "naive")) g_engine = ENG_NAIVE;
            else if (!strcmp(optarg, "heap")) g_engine = ENG_HEAP;
            else if (!strcmp(optarg, "timerfd")) g_engine = ENG_TIMERFD;
            else { fprintf(stderr, "engine must be naive|heap|timerfd\n"); return 2; }
            break;
        case 1000: g_tick_ns = (int64_t)(atof(optarg) * 1e6); if (g_tick_ns < 100000) g_tick_ns = 100000; break;
        case 1001: g_slack_ns = (int64_t)(atof(optarg) * 1e6); if (g_slack_ns < 0) g_slack_ns = 0; break;
        case 1002: g_preload = atol(optarg); break;
        case 1003: g_rate = atof(optarg); break;
        case 1004: g_action = optarg; break;
        case 1005: g_uidir = optarg; break;
        case 1006: g_public = 1; break;
        case 1007: g_datadir = optarg; break;
        case 1008: {
            int k = -1;
            for (int i = 0; i < 5; i++) if (!strcmp(optarg, g_dur_name[i])) k = i;
            if (k < 0) { fprintf(stderr, "durability must be none|os|periodic|group|fsync\n"); return 2; }
            g_dur = k; dur_given = 1;
            break;
        }
        case 1009: g_commit_ms = atof(optarg); if (g_commit_ms < 0.1) g_commit_ms = 0.1; break;
        case 1010: g_compact_kb = atol(optarg); if (g_compact_kb < 1) g_compact_kb = 1; break;
        case 1011: g_token = optarg; break;
        case 1017: g_nworkers = atoi(optarg) < 1 ? 1 : atoi(optarg) > MAXWORKERS ? MAXWORKERS : atoi(optarg); break;
        case 1013: g_maxjobs = atoi(optarg) < 1 ? 1 : atoi(optarg); break;
        case 1014: g_job_timeout = atoi(optarg) < 0 ? 0 : atoi(optarg); break;
        case 1015: cron_test = optarg; break;
        case 1016: cron_after = atoll(optarg); break;
        case 1012: {
            char *eq = strchr(optarg, '=');
            if (!eq || eq == optarg || g_nact >= MAXACT) { fprintf(stderr, "--action NAME=COMMAND (max %d)\n", MAXACT - 1); return 2; }
            *eq = 0;
            g_act_name[g_nact] = optarg; g_act_cmd[g_nact] = eq + 1; g_nact++;
            break;
        }
        default:
            fprintf(stderr,
                "usage: %s [-p PORT] [--engine naive|heap|timerfd] [--tick-ms N (naive)] [--slack-ms N]\n"
                "          [--preload N far-future alarms] [--rate N alarms/s due in 0.5-2.5 s]\n"
                "          [--on-fire \"shell command\"] [--action NAME=\"command\" ...] [--ui DIR]\n"
                "          [--threads N I/O worker threads (SO_REUSEPORT)] [--max-jobs N concurrent job processes] [--job-timeout SECONDS]\n"
                "          [--data-dir DIR] [--durability none|os|periodic|group|fsync] [--commit-ms N] [--compact-kb N]\n"
                "          [--public --token SECRET]   (--token can also come from $ALARMD_TOKEN)\n", argv[0]);
            return c == 'h' ? 0 : 2;
        }
    }
    if (cron_test) {                                    /* developer aid: print the next 5 run times, then exit */
        cron_t cr;
        if (cron_parse(cron_test, &cr) < 0) { puts("invalid"); return 1; }
        int64_t t = cron_after;
        if (!t) { struct timespec n; clock_gettime(CLOCK_REALTIME, &n); t = (int64_t)n.tv_sec * 1000; }
        for (int i = 0; i < 5; i++) { t = cron_next(&cr, t); printf("%lld\n", (long long)t); if (t < 0) break; }
        return 0;
    }
    if (!g_token && getenv("ALARMD_TOKEN") && *getenv("ALARMD_TOKEN")) g_token = getenv("ALARMD_TOKEN");
    if (g_public && !g_token) { fprintf(stderr, "alarmd: refusing --public without --token (anyone on the network could run your actions)\n"); return 2; }
    if (g_datadir && !dur_given) g_dur = DUR_GROUP;
    if (!g_datadir && g_dur != DUR_NONE) { fprintf(stderr, "alarmd: --durability needs --data-dir\n"); return 2; }
    if (g_datadir && g_dur == DUR_NONE) g_datadir = NULL;
    g_act_cmd[0] = g_action;
    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sig;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sigset_t blk;                                        /* only the main thread (worker 0) takes SIGINT/SIGTERM */
    sigemptyset(&blk); sigaddset(&blk, SIGINT); sigaddset(&blk, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &blk, NULL);

    pthread_condattr_t ca;
    pthread_condattr_init(&ca);
    pthread_condattr_setclock(&ca, CLOCK_MONOTONIC);
    pthread_cond_init(&CV, &ca);
    htab = calloc((size_t)1 << HBITS, sizeof *htab);
    struct timespec rt;
    clock_gettime(CLOCK_REALTIME, &rt);
    g_start_ns = mono_ns();
    g_wall_off = ((int64_t)rt.tv_sec * 1000000000LL + rt.tv_nsec) - g_start_ns;
    g_io_thr = pthread_self();

    pthread_mutex_lock(&M);
    if (g_datadir) wal_start();
    for (long i = 0; i < g_preload; i++)
        store_add(g_start_ns + 3600LL * 1000000000LL + (int64_t)(xrand() % (3600ULL * 1000000000ULL)), "", 1);
    g_head_changed = 0;
    pthread_mutex_unlock(&M);

    for (int i = 0; i < g_nworkers; i++) {
        worker_t *w = &g_workers[i];
        w->id = i;
        w->ep = epoll_create1(EPOLL_CLOEXEC);
        w->tmp = malloc(RING * sizeof *w->tmp);
        w->lfd = listen_socket();
        conn_t *lc = calloc(1, sizeof *lc), *ec = calloc(1, sizeof *ec);
        lc->type = T_LISTEN; lc->fd = w->lfd;
        w->lconn = lc; w->econn = ec;
        struct epoll_event le = {.events = EPOLLIN, .data.ptr = lc};
        epoll_ctl(w->ep, EPOLL_CTL_ADD, w->lfd, &le);
        w->evfd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        ec->type = T_EVFD; ec->fd = w->evfd;
        le.data.ptr = ec;
        epoll_ctl(w->ep, EPOLL_CTL_ADD, w->evfd, &le);
    }
    g_ep = g_ep0 = g_workers[0].ep;
    g_evfd = g_workers[0].evfd;
    WK = &g_workers[0];
    struct epoll_event e = {.events = EPOLLIN};

    if (g_engine == ENG_TIMERFD) {
        g_tfd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
        static conn_t tc = {.type = T_TFD};
        tc.fd = g_tfd;
        e.data.ptr = &tc;
        epoll_ctl(g_ep, EPOLL_CTL_ADD, g_tfd, &e);
        pthread_mutex_lock(&M);
        rearm();
        pthread_mutex_unlock(&M);
    } else {
        pthread_create(&g_timer_thr, NULL, g_engine == ENG_NAIVE ? timer_naive : timer_heap, NULL);
        g_have_timer_thr = 1;
    }
    if (g_rate > 0) { pthread_create(&g_gen_thr, NULL, gen_thread, NULL); g_have_gen_thr = 1; }

    static const char *names[] = {"naive polling", "min-heap + condvar thread", "epoll + timerfd"};
    printf("alarmd http://%s:%d  engine=%s", g_public ? "0.0.0.0" : "127.0.0.1", g_port, names[g_engine]);
    if (g_engine == ENG_NAIVE) printf(" (tick %.3f ms)", g_tick_ns / 1e6);
    if (g_slack_ns) printf(" slack=%.3f ms", g_slack_ns / 1e6);
    printf(" workers=%d preload=%ld rate=%.0f/s\n", g_nworkers, g_preload, g_rate);
    fflush(stdout);

    for (int i = 1; i < g_nworkers; i++) pthread_create(&g_workers[i].thr, NULL, worker_main, &g_workers[i]);
    pthread_sigmask(SIG_UNBLOCK, &blk, NULL);
    io_loop();

    __atomic_store_n(&g_stop, 1, __ATOMIC_RELAXED);
    for (int i = 1; i < g_nworkers; i++) { poke_worker(i); pthread_join(g_workers[i].thr, NULL); }
    pthread_mutex_lock(&M);
    pthread_cond_signal(&CV);
    pthread_mutex_unlock(&M);
    if (g_have_timer_thr) pthread_join(g_timer_thr, NULL);
    if (g_have_gen_thr) pthread_join(g_gen_thr, NULL);
    if (g_walfd >= 0) {
        if (g_have_wal_thr) {
            pthread_mutex_lock(&W);
            __atomic_store_n(&g_wal_stop, 1, __ATOMIC_RELAXED);
            pthread_cond_signal(&WCV);
            pthread_mutex_unlock(&W);
            pthread_join(g_wal_thr, NULL);
        }
        wal_flush(g_dur != DUR_OS);
        close(g_walfd);
    }
    printf("alarmd: stopped (fired %llu alarms)\n", (unsigned long long)st_fired);
    return 0;
}
