/*
 * v6_hybrid - multi-PROCESS x multi-THREAD epoll web server.
 *
 *   master process (supervisor, no threads)
 *     |- worker process 0 --- thread 0..T-1, each: own epoll + own SO_REUSEPORT listener
 *     |- worker process 1 --- thread 0..T-1
 *     '- ...
 *
 * Features (each one addresses a limitation of v1-v5):
 *   - idle / slow-client timeouts (O(1) LRU lists, no per-connection timers)
 *   - dual-stack IPv6 + IPv4 listeners, percent-decoded URLs
 *   - HTTP/1.1 keep-alive and request pipelining
 *   - zero syscalls for file access: files are cached in RAM at startup (small)
 *     or kept as open fds for sendfile() (big); cache is shared copy-on-write
 *     between worker processes because it is built before fork()
 *   - built-in observability that works everywhere (WSL2, containers, Kaggle):
 *     per-thread syscall / context-switch / request counters in shared memory,
 *     served as JSON on GET /__stats  (no perf or strace required)
 *   - supervision: crashed workers are respawned, SIGHUP reloads the file cache,
 *     SIGTERM/SIGINT drain connections and exit cleanly
 */
#include "common.h"

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/sendfile.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define MAXP 64
#define MAXT 64
#define MAXEV 512
#define INBUF 8192
#define TICK_MS 500

/* ------------------------------------------------------------ statistics */
typedef struct {
    unsigned long accepts, requests, bytes;
    unsigned long to_header, to_idle;                 /* connections timed out */
    unsigned long sc_accept, sc_read, sc_send, sc_epoll;   /* syscall counts   */
    unsigned long vcsw, ivcsw;                        /* context switches      */
    long active;
    unsigned long pid_requests;                       /* unused padding helper */
} __attribute__((aligned(64))) slot_t;

typedef struct {
    unsigned nprocs, nthreads;
    unsigned long respawns;
    time_t start;
    slot_t slots[MAXP * MAXT];
} shm_t;

static shm_t *S;
static const opts_t *O;
static __thread slot_t L;          /* thread-local counters, published every tick */
static __thread slot_t *MYSLOT;

static volatile sig_atomic_t g_stop, g_reload;

static void publish(void) { *MYSLOT = L; }

typedef struct { slot_t sum; unsigned long per_proc[MAXP]; } agg_t;

static void aggregate(agg_t *a) {
    memset(a, 0, sizeof *a);
    for (unsigned p = 0; p < S->nprocs; p++)
        for (unsigned t = 0; t < S->nthreads; t++) {
            const slot_t *s = &S->slots[p * S->nthreads + t];
            a->sum.accepts += s->accepts;   a->sum.requests += s->requests;
            a->sum.bytes += s->bytes;       a->sum.to_header += s->to_header;
            a->sum.to_idle += s->to_idle;   a->sum.sc_accept += s->sc_accept;
            a->sum.sc_read += s->sc_read;   a->sum.sc_send += s->sc_send;
            a->sum.sc_epoll += s->sc_epoll; a->sum.vcsw += s->vcsw;
            a->sum.ivcsw += s->ivcsw;       a->sum.active += s->active;
            a->per_proc[p] += s->requests;
        }
}

static size_t stats_json(char *out, size_t cap) {
    agg_t a;
    aggregate(&a);
    size_t n = (size_t)snprintf(out, cap,
        "{\"uptime_s\":%ld,\"procs\":%u,\"threads_per_proc\":%u,\"respawns\":%lu,"
        "\"active_conns\":%ld,\"accepts\":%lu,\"requests\":%lu,\"bytes\":%lu,"
        "\"timeouts\":{\"header\":%lu,\"idle\":%lu},"
        "\"syscalls\":{\"accept4\":%lu,\"read\":%lu,\"send_writev_sendfile\":%lu,\"epoll_wait\":%lu},"
        "\"ctx_switches\":{\"voluntary\":%lu,\"involuntary\":%lu},"
        "\"requests_per_process\":[",
        (long)(time(NULL) - S->start), S->nprocs, S->nthreads, S->respawns,
        a.sum.active, a.sum.accepts, a.sum.requests, a.sum.bytes, a.sum.to_header,
        a.sum.to_idle, a.sum.sc_accept, a.sum.sc_read, a.sum.sc_send, a.sum.sc_epoll,
        a.sum.vcsw, a.sum.ivcsw);
    for (unsigned p = 0; p < S->nprocs && n + 32 < cap; p++)
        n += (size_t)snprintf(out + n, cap - n, "%s%lu", p ? "," : "", a.per_proc[p]);
    n += (size_t)snprintf(out + n, cap - n, "]}\n");
    return n < cap ? n : cap - 1;
}

/* ---------------------------------------------------------- time + lists */
static uint64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC_COARSE, &ts);          /* vDSO: no syscall */
    return (uint64_t)ts.tv_sec * 1000 + (uint64_t)ts.tv_nsec / 1000000;
}

enum { L_NONE = 0, L_IDLE = 1, L_ACTIVE = 2 };

typedef struct conn {
    int fd, kind;                                   /* kind: 0 conn, 1 listener */
    struct conn *prev, *next;
    int list;
    uint64_t last_ms;
    char in[INBUF];
    size_t inlen, reqlen;
    char hdr[512];
    size_t hlen, hoff;
    char *dyn;                                      /* body of /__stats */
    const cache_entry_t *ce;
    size_t fsize, boff;
    int head, ka, writing, drained;
} conn_t;

typedef struct { conn_t *head, *tail; } dl_t;

static __thread dl_t lists[3];
static __thread conn_t *freelist;                   /* avoid malloc/free churn */
static __thread uint64_t NOW;

static void list_del(conn_t *c) {
    if (!c->list) return;
    dl_t *l = &lists[c->list];
    if (c->prev) c->prev->next = c->next; else l->head = c->next;
    if (c->next) c->next->prev = c->prev; else l->tail = c->prev;
    c->prev = c->next = NULL;
    c->list = L_NONE;
}

/* Move to the tail of list `which` and stamp the activity time. */
static void touch(conn_t *c, int which) {
    list_del(c);
    dl_t *l = &lists[which];
    c->list = which;
    c->last_ms = NOW;
    c->prev = l->tail;
    c->next = NULL;
    if (l->tail) l->tail->next = c; else l->head = c;
    l->tail = c;
}

static conn_t *conn_new(int fd, int kind) {
    conn_t *c = freelist;
    if (c) freelist = c->next;
    else if (!(c = malloc(sizeof *c))) return NULL;
    c->fd = fd; c->kind = kind;
    c->prev = c->next = NULL; c->list = L_NONE;
    c->inlen = c->reqlen = c->hlen = c->hoff = c->fsize = c->boff = 0;
    c->dyn = NULL; c->ce = NULL;
    c->head = c->ka = c->writing = c->drained = 0;
    return c;
}

static void conn_close(conn_t *c) {
    list_del(c);
    close(c->fd);                    /* removes it from the epoll set as well */
    free(c->dyn);
    L.active--;
    c->next = freelist;
    freelist = c;
}

/* ----------------------------------------------------- request handling */
static void reset_response(conn_t *c) {
    free(c->dyn);
    c->dyn = NULL; c->ce = NULL;
    c->hlen = c->hoff = c->fsize = c->boff = 0;
    c->head = c->ka = c->writing = 0;
}

/* Build the response for the complete request at c->in[0 .. c->reqlen). */
static void prepare(conn_t *c, int bad) {
    req_t rq;
    char norm[1100];
    int st = 400;
    c->ka = 0;
    if (!bad) {
        char saved = c->in[c->reqlen - 2];
        c->in[c->reqlen - 2] = 0;            /* parser needs a NUL terminator */
        st = parse_request(c->in, &rq);
        c->in[c->reqlen - 2] = saved;
        if (!st) st = normalize_url(rq.path, norm, sizeof norm);
    }
    if (!st) {
        c->head = rq.head;
        c->ka = O->keepalive && rq.keepalive && !g_stop;
        if (!strcmp(norm, "/__stats")) {
            c->dyn = malloc(2048);
            size_t n = c->dyn ? stats_json(c->dyn, 2048) : 0;
            c->fsize = n;
            c->hlen = build_header(c->hdr, sizeof c->hdr, 200, "application/json", n, c->ka);
            return;
        }
        const cache_entry_t *e = cache_lookup(norm);
        if (e) { c->ce = e; c->fsize = e->size; return; }
        st = 404;
    }
    c->ka = 0;
    c->hlen = build_error(c->hdr, sizeof c->hdr, st);
}

/* 0 = response complete, 1 = would block, -1 = error / peer gone. */
static int flush(conn_t *c) {
    for (;;) {
        const char *h = c->ce ? (c->ka ? c->ce->hdr_ka : c->ce->hdr_cl) : c->hdr;
        size_t hl = c->ce ? (c->ka ? c->ce->hdr_ka_len : c->ce->hdr_cl_len) : c->hlen;
        size_t body = c->head ? 0 : c->fsize;
        const char *mem = c->dyn ? c->dyn : (c->ce ? c->ce->data : NULL);
        ssize_t w = -1;

        if (c->hoff < hl) {
            if (mem && body && c->boff == 0) {          /* header+body: 1 syscall */
                struct iovec iov[2] = {{(void *)(h + c->hoff), hl - c->hoff},
                                       {(void *)mem, body}};
                w = writev(c->fd, iov, 2);
                L.sc_send++;
                if (w > 0) {
                    L.bytes += (unsigned long)w;
                    size_t rem = (size_t)w, hrem = hl - c->hoff;
                    if (rem >= hrem) { c->hoff = hl; c->boff = rem - hrem; }
                    else c->hoff += rem;
                    touch(c, L_ACTIVE);
                    continue;
                }
            } else {                                    /* big file: header first */
                w = send(c->fd, h + c->hoff, hl - c->hoff,
                         MSG_NOSIGNAL | (body ? MSG_MORE : 0));
                L.sc_send++;
                if (w > 0) { L.bytes += (unsigned long)w; c->hoff += (size_t)w; continue; }
            }
        } else if (c->boff < body) {
            if (mem) {
                w = send(c->fd, mem + c->boff, body - c->boff, MSG_NOSIGNAL);
            } else {
                off_t off = (off_t)c->boff;
                w = sendfile(c->fd, c->ce->fd, &off, body - c->boff);
            }
            L.sc_send++;
            if (w > 0) { L.bytes += (unsigned long)w; c->boff += (size_t)w; touch(c, L_ACTIVE); continue; }
        } else {
            return 0;
        }
        if (w < 0 && errno == EINTR) continue;
        if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return 1;
        return -1;
    }
}

/* Drive a connection as far as possible. Returns 0 = keep, -1 = closed. */
static int drive(conn_t *c) {
    for (;;) {
        if (!c->writing) {
            int bad = 0;
            for (;;) {
                char *he = c->inlen >= 4 ? memmem(c->in, c->inlen, "\r\n\r\n", 4) : NULL;
                if (he) { c->reqlen = (size_t)(he - c->in) + 4; break; }
                if (c->inlen >= INBUF) { bad = 1; c->reqlen = c->inlen; break; }
                /* Edge-triggered: a short read means the socket is drained, and any
                 * later arrival raises a new edge, so we can skip the EAGAIN probe
                 * read (saves one syscall per keep-alive request). */
                if (c->drained) return 0;
                size_t want = INBUF - c->inlen;
                ssize_t r = read(c->fd, c->in + c->inlen, want);
                L.sc_read++;
                if (r > 0) {
                    c->drained = (size_t)r < want;
                    c->inlen += (size_t)r;
                    touch(c, L_ACTIVE);          /* leaves the idle list on first byte */
                    continue;
                }
                if (r == 0) { conn_close(c); return -1; }
                if (errno == EINTR) continue;
                if (errno == EAGAIN || errno == EWOULDBLOCK) return 0;
                conn_close(c);
                return -1;
            }
            prepare(c, bad);
            c->writing = 1;
        }
        int f = flush(c);
        if (f == 1) return 0;                    /* wait for the EPOLLOUT edge */
        if (f < 0) { conn_close(c); return -1; }
        L.requests++;
        if (!c->ka) { conn_close(c); return -1; }
        /* keep-alive: drop the finished request, keep any pipelined bytes */
        memmove(c->in, c->in + c->reqlen, c->inlen - c->reqlen);
        c->inlen -= c->reqlen;
        reset_response(c);
        if (c->inlen == 0) touch(c, L_IDLE);     /* now waiting for next request */
    }
}

/* ------------------------------------------------------------ worker thread */
typedef struct { unsigned p, t; } targ_t;
static int *g_cpus, g_ncpus;

static void sweep(void) {
    struct { int which; uint64_t limit; unsigned long *ctr; } z[2] = {
        {L_ACTIVE, (uint64_t)O->header_timeout * 1000, &L.to_header},
        {L_IDLE, (uint64_t)O->idle_timeout * 1000, &L.to_idle}};
    for (int i = 0; i < 2; i++) {
        conn_t *c;
        while ((c = lists[z[i].which].head) && NOW - c->last_ms >= z[i].limit) {
            (*z[i].ctr)++;
            conn_close(c);
        }
    }
}

static void *worker_thread(void *arg) {
    targ_t *ta = arg;
    MYSLOT = &S->slots[ta->p * S->nthreads + ta->t];
    if (O->use_affinity && g_ncpus > 0) {
        cpu_set_t cs;
        CPU_ZERO(&cs);
        CPU_SET(g_cpus[(ta->p * S->nthreads + ta->t) % g_ncpus], &cs);
        pthread_setaffinity_np(pthread_self(), sizeof cs, &cs);
    }
    int ep = epoll_create1(EPOLL_CLOEXEC);
    int lfd = make_listener(O, 1, 1);               /* own SO_REUSEPORT socket */
    NOW = now_ms();
    conn_t *lc = conn_new(lfd, 1);
    struct epoll_event ev = {.events = EPOLLIN, .data.ptr = lc};
    epoll_ctl(ep, EPOLL_CTL_ADD, lfd, &ev);
    L.active = 0;

    struct epoll_event evs[MAXEV];
    uint64_t drain_deadline = 0;
    int draining = 0;
    for (;;) {
        int n = epoll_wait(ep, evs, MAXEV, draining ? 100 : TICK_MS);
        L.sc_epoll++;
        NOW = now_ms();
        for (int i = 0; i < n; i++) {
            conn_t *c = evs[i].data.ptr;
            if (c->kind == 1) {
                for (int k = 0; k < 16; k++) {      /* level-triggered: bounded batch */
                    int fd = accept4(c->fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
                    L.sc_accept++;
                    if (fd < 0) break;
                    conn_t *nc = conn_new(fd, 0);
                    if (!nc) { close(fd); break; }
                    struct epoll_event ce = {.events = EPOLLIN | EPOLLOUT | EPOLLET,
                                             .data.ptr = nc};
                    if (epoll_ctl(ep, EPOLL_CTL_ADD, fd, &ce) < 0) {
                        nc->next = freelist; freelist = nc; close(fd); continue;
                    }
                    L.accepts++;
                    L.active++;
                    touch(nc, L_ACTIVE);
                    drive(nc);
                }
            } else {
                c->drained = 0;                     /* new edge: socket may hold data */
                drive(c);
            }
        }
        sweep();
        struct rusage ru;
        if (getrusage(RUSAGE_THREAD, &ru) == 0) {
            L.vcsw = (unsigned long)ru.ru_nvcsw;
            L.ivcsw = (unsigned long)ru.ru_nivcsw;
        }
        publish();

        if (g_stop) {                               /* graceful drain */
            if (!draining) {
                draining = 1;
                drain_deadline = NOW + 3000;
                close(lfd);                         /* stop accepting */
                conn_t *c;
                while ((c = lists[L_IDLE].head)) conn_close(c);
            }
            if (L.active == 0 || NOW >= drain_deadline) break;
        }
    }
    publish();
    return NULL;
}

/* ------------------------------------------------------------ worker process */
static void on_term(int sig) { (void)sig; g_stop = 1; }
static void on_hup(int sig) { (void)sig; g_reload = 1; }

static void run_worker(unsigned p) {
    signal(SIGHUP, SIG_IGN);
    pthread_t th[MAXT];
    targ_t ta[MAXT];
    for (unsigned t = 0; t < S->nthreads; t++) {
        ta[t].p = p; ta[t].t = t;
        if (pthread_create(&th[t], NULL, worker_thread, &ta[t]) != 0) { perror("pthread_create"); _exit(1); }
    }
    for (unsigned t = 0; t < S->nthreads; t++) pthread_join(th[t], NULL);
    _exit(0);
}

/* -------------------------------------------------------------------- master */
static pid_t pids[MAXP];
static time_t born[MAXP];

static void spawn(unsigned p) {
    pid_t pid = fork();
    if (pid < 0) { perror("fork"); return; }
    if (pid == 0) run_worker(p);
    pids[p] = pid;
    born[p] = time(NULL);
}

static void kill_all(int sig) {
    for (unsigned p = 0; p < S->nprocs; p++) if (pids[p] > 0) kill(pids[p], sig);
}

int main(int argc, char **argv) {
    static opts_t o = {.port = 8080, .backlog = 4096, .root = "www", .keepalive = 1,
                       .use_writev = 1, .idle_timeout = 10, .header_timeout = 5,
                       .cache_max = 262144};
    opts_parse(&o, argc, argv);
    O = &o;

    cpu_set_t allowed;
    CPU_ZERO(&allowed);
    sched_getaffinity(0, sizeof allowed, &allowed);
    g_cpus = calloc(CPU_SETSIZE, sizeof *g_cpus);
    for (int i = 0; i < CPU_SETSIZE; i++) if (CPU_ISSET(i, &allowed)) g_cpus[g_ncpus++] = i;
    if (g_ncpus < 1) g_ncpus = 1;

    /* Auto topology: use every allowed core; 2 processes once there are >= 4 cores
     * (process isolation + fewer threads per epoll domain), else 1 process. */
    if (o.procs == 0 && o.threads == 0) { o.procs = g_ncpus >= 4 ? 2 : 1; }
    if (o.procs == 0) o.procs = 1;
    if (o.threads == 0) o.threads = (g_ncpus + o.procs - 1) / o.procs;
    if (o.threads > MAXT) o.threads = MAXT;
    if (o.threads < 1) o.threads = 1;

    install_signals();
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_term;
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);
    sa.sa_handler = on_hup;
    sigaction(SIGHUP, &sa, NULL);

    /* Fail fast (in the master) if the port can't be bound. */
    int probe = make_listener(&o, 1, 1);
    close(probe);

    int ncached = cache_init(&o);                  /* before fork(): shared COW */
    S = mmap(NULL, sizeof *S, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (S == MAP_FAILED) { perror("mmap"); return 1; }
    S->nprocs = (unsigned)o.procs;
    S->nthreads = (unsigned)o.threads;
    S->start = time(NULL);

    printf("v6_hybrid listening on :%d (%s) root=%s cached=%d files | %d process(es) x %d thread(s) "
           "on %d CPU(s) | idle=%ds header=%ds cache-max=%d keepalive=%d affinity=%d\n",
           o.port, g_listen_family == AF_INET6 ? "dual-stack IPv6+IPv4" : "IPv4 only (no IPv6 on this host)", o.root, ncached, o.procs, o.threads, g_ncpus, o.idle_timeout,
           o.header_timeout, o.cache_max, o.keepalive, o.use_affinity);
    fflush(stdout);

    for (unsigned p = 0; p < S->nprocs; p++) spawn(p);

    agg_t prev;
    memset(&prev, 0, sizeof prev);
    time_t last_stat = time(NULL);
    int quick_deaths = 0, stopping = 0;
    time_t stop_at = 0;
    for (;;) {
        int st;
        pid_t pid;
        while ((pid = waitpid(-1, &st, WNOHANG)) > 0) {
            for (unsigned p = 0; p < S->nprocs; p++) {
                if (pids[p] != pid) continue;
                pids[p] = 0;
                if (stopping) break;
                S->respawns++;
                if (time(NULL) - born[p] < 2 && ++quick_deaths > 3 * (int)S->nprocs) {
                    fprintf(stderr, "workers keep dying at startup, giving up\n");
                    kill_all(SIGKILL);
                    return 1;
                }
                fprintf(stderr, "worker %u (pid %d) exited (status %d), respawning\n", p, pid, st);
                spawn(p);
            }
        }
        if (g_stop && !stopping) { stopping = 1; stop_at = time(NULL); kill_all(SIGTERM); }
        if (stopping) {
            int alive = 0;
            for (unsigned p = 0; p < S->nprocs; p++) if (pids[p] > 0) alive++;
            if (!alive) break;
            if (time(NULL) - stop_at > 6) { kill_all(SIGKILL); }
        }
        if (g_reload && !stopping) {                /* SIGHUP: rebuild cache, restart workers */
            g_reload = 0;
            cache_free();
            ncached = cache_init(&o);
            printf("reload: cached %d files, restarting workers\n", ncached);
            fflush(stdout);
            for (unsigned p = 0; p < S->nprocs; p++) {
                pid_t old = pids[p];
                if (old > 0) { kill(old, SIGKILL); waitpid(old, NULL, 0); }
                spawn(p);
            }
        }
        if (o.stats_interval > 0 && time(NULL) - last_stat >= o.stats_interval) {
            agg_t a;
            aggregate(&a);
            double dt = (double)(time(NULL) - last_stat);
            printf("[stats] %.0f req/s  conns=%ld  total_req=%lu  timeouts(h/i)=%lu/%lu  "
                   "syscalls/req=%.2f  ctxsw(v/i)=%lu/%lu\n",
                   (double)(a.sum.requests - prev.sum.requests) / dt, a.sum.active,
                   a.sum.requests, a.sum.to_header, a.sum.to_idle,
                   a.sum.requests ? (double)(a.sum.sc_accept + a.sum.sc_read + a.sum.sc_send + a.sum.sc_epoll) / (double)a.sum.requests : 0.0,
                   a.sum.vcsw, a.sum.ivcsw);
            fflush(stdout);
            prev = a;
            last_stat = time(NULL);
        }
        struct timespec ts = {0, 100 * 1000 * 1000};
        nanosleep(&ts, NULL);
    }
    printf("v6_hybrid: clean shutdown\n");
    return 0;
}
