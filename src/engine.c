#include "engine.h"

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/sendfile.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

#define MAX_EVENTS 256

typedef struct {
    int fd;
    int is_listener;
    /* request */
    char in[REQ_MAX];
    size_t inlen;
    /* response */
    char hdr[512];                 /* header (or whole error response)   */
    size_t hlen, hoff;
    const cache_entry_t *ce;       /* cache path                          */
    int ffd;                       /* file path (-1 if none)              */
    size_t fsize, boff;            /* body size / bytes of body already sent */
    int head, ka, writing;
} conn_t;

static const opts_t *O;
static const char *NAME;
static int *g_cpus, g_ncpus;
static int g_shared_listener = -1;

static void conn_reset(conn_t *c) {
    if (c->ffd >= 0) close(c->ffd);
    c->ffd = -1;
    c->inlen = c->hlen = c->hoff = c->fsize = c->boff = 0;
    c->ce = NULL;
    c->head = c->ka = c->writing = 0;
}

static void conn_close(conn_t *c) {
    if (c->ffd >= 0) close(c->ffd);
    close(c->fd);                  /* also removes it from the epoll set */
    free(c);
}

/* Build the response for the request currently in c->in. */
static void prepare(conn_t *c) {
    req_t rq;
    char norm[1100], path[2048];
    int st = parse_request(c->in, &rq);
    if (!st) st = normalize_url(rq.path, norm, sizeof norm);
    c->head = rq.head;
    c->ka = (O->keepalive && rq.keepalive);

    if (!st && O->use_cache) {
        const cache_entry_t *e = cache_lookup(norm);
        if (e) { c->ce = e; c->fsize = e->size; return; }
        st = 404;
    } else if (!st) {
        st = fs_path(O, norm, path, sizeof path);
        if (!st) {
            int f = open(path, O_RDONLY | O_CLOEXEC);
            struct stat sb;
            if (f >= 0 && fstat(f, &sb) == 0 && S_ISREG(sb.st_mode)) {
                c->ffd = f;
                c->fsize = (size_t)sb.st_size;
                c->hlen = build_header(c->hdr, sizeof c->hdr, 200, mime_for(norm),
                                       c->fsize, c->ka);
                return;
            }
            if (f >= 0) close(f);
            st = 404;
        }
    }
    c->ka = 0;
    c->hlen = build_error(c->hdr, sizeof c->hdr, st);
    c->fsize = 0;
}

/* 0 = response complete, 1 = would block, -1 = error / peer gone. */
static int flush(conn_t *c) {
    for (;;) {
        const char *h = c->ce ? (c->ka ? c->ce->hdr_ka : c->ce->hdr_cl) : c->hdr;
        size_t hl = c->ce ? (c->ka ? c->ce->hdr_ka_len : c->ce->hdr_cl_len) : c->hlen;
        size_t body = c->head ? 0 : c->fsize;
        ssize_t w;

        if (c->hoff < hl) {
            if (c->ce && O->use_writev && body && c->boff == 0) {
                struct iovec iov[2] = {{(void *)(h + c->hoff), hl - c->hoff},
                                       {(void *)c->ce->data, body}};
                w = writev(c->fd, iov, 2);
                if (w > 0) {
                    size_t rem = (size_t)w, hrem = hl - c->hoff;
                    if (rem >= hrem) { c->hoff = hl; c->boff = rem - hrem; }
                    else c->hoff += rem;
                    continue;
                }
            } else {
                /* MSG_MORE: a body follows, so let the kernel coalesce header+body.
                 * Without it, header and body leave as two small segments and
                 * Nagle + delayed-ACK stalls keep-alive requests for ~40 ms. */
                w = send(c->fd, h + c->hoff, hl - c->hoff,
                         MSG_NOSIGNAL | (body ? MSG_MORE : 0));
                if (w > 0) { c->hoff += (size_t)w; continue; }
            }
        } else if (c->boff < body) {
            if (c->ce) {
                w = send(c->fd, c->ce->data + c->boff, body - c->boff, MSG_NOSIGNAL);
            } else if (O->use_sendfile) {
                off_t off = (off_t)c->boff;
                w = sendfile(c->fd, c->ffd, &off, body - c->boff);
            } else {
                char buf[16384];
                ssize_t r = pread(c->ffd, buf, sizeof buf < body - c->boff ? sizeof buf : body - c->boff, (off_t)c->boff);
                if (r <= 0) return -1;
                w = send(c->fd, buf, (size_t)r, MSG_NOSIGNAL);
            }
            if (w > 0) { c->boff += (size_t)w; continue; }
        } else {
            return 0;
        }
        /* w <= 0 here */
        if (w < 0 && errno == EINTR) continue;
        if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return 1;
        return -1;
    }
}

/* Drive a connection as far as it can go. Returns 0 to keep, -1 if closed. */
static int drive(conn_t *c) {
    for (;;) {
        if (!c->writing) {
            for (;;) {                        /* edge-triggered: drain socket */
                ssize_t r = read(c->fd, c->in + c->inlen, sizeof c->in - 1 - c->inlen);
                if (r > 0) {
                    c->inlen += (size_t)r;
                    c->in[c->inlen] = 0;
                    if (strstr(c->in, "\r\n\r\n")) { c->writing = 1; break; }
                    if (c->inlen >= sizeof c->in - 1) {      /* header too big */
                        c->hlen = build_error(c->hdr, sizeof c->hdr, 400);
                        c->ka = 0; c->writing = 1; break;
                    }
                    continue;
                }
                if (r == 0) { conn_close(c); return -1; }
                if (errno == EINTR) continue;
                if (errno == EAGAIN || errno == EWOULDBLOCK) return 0;
                conn_close(c);
                return -1;
            }
            if (c->hlen == 0) prepare(c);
        }
        int f = flush(c);
        if (f == 1) return 0;                 /* wait for EPOLLOUT edge */
        if (f < 0 || !c->ka) { conn_close(c); return -1; }
        conn_reset(c);                        /* keep-alive: next request */
    }
}

static conn_t *new_conn(int fd, int listener) {
    conn_t *c = calloc(1, sizeof *c);
    c->fd = fd;
    c->ffd = -1;
    c->is_listener = listener;
    return c;
}

static void *worker(void *arg) {
    long id = (long)arg;
    if (O->use_affinity && g_ncpus > 0) {
        cpu_set_t cs;
        CPU_ZERO(&cs);
        CPU_SET(g_cpus[id % g_ncpus], &cs);
        pthread_setaffinity_np(pthread_self(), sizeof cs, &cs);
    }
    int ep = epoll_create1(EPOLL_CLOEXEC);
    int lfd = O->use_reuseport ? make_listener(O, 1, 1) : g_shared_listener;
    conn_t *lc = new_conn(lfd, 1);
    struct epoll_event ev = {.events = EPOLLIN | (O->use_reuseport ? 0 : EPOLLEXCLUSIVE),
                             .data.ptr = lc};
    epoll_ctl(ep, EPOLL_CTL_ADD, lfd, &ev);

    struct epoll_event evs[MAX_EVENTS];
    for (;;) {
        int n = epoll_wait(ep, evs, MAX_EVENTS, -1);
        for (int i = 0; i < n; i++) {
            conn_t *c = evs[i].data.ptr;
            if (c->is_listener) {
                for (;;) {
                    int fd = accept4(c->fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
                    if (fd < 0) break;        /* EAGAIN, EMFILE, ... */
                    conn_t *nc = new_conn(fd, 0);
                    struct epoll_event ce = {.events = EPOLLIN | EPOLLOUT | EPOLLET,
                                             .data.ptr = nc};
                    if (epoll_ctl(ep, EPOLL_CTL_ADD, fd, &ce) < 0) { conn_close(nc); continue; }
                    drive(nc);                /* request is often already there */
                }
            } else {
                drive(c);
            }
        }
    }
    return NULL;
}

void engine_run(const opts_t *o, const char *name) {
    O = o;
    NAME = name;
    install_signals();

    cpu_set_t allowed;
    CPU_ZERO(&allowed);
    sched_getaffinity(0, sizeof allowed, &allowed);
    g_cpus = calloc(CPU_SETSIZE, sizeof *g_cpus);
    for (int i = 0; i < CPU_SETSIZE; i++)
        if (CPU_ISSET(i, &allowed)) g_cpus[g_ncpus++] = i;

    if (o->use_cache) {
        int n = cache_init(o);
        printf("%s: cached %d files from %s\n", name, n, o->root);
    }
    if (!o->use_reuseport) g_shared_listener = make_listener(o, 1, 0);
    opts_print(o, name);

    pthread_t *t = calloc((size_t)o->threads, sizeof *t);
    for (long i = 0; i < o->threads; i++) pthread_create(&t[i], NULL, worker, (void *)i);
    for (int i = 0; i < o->threads; i++) pthread_join(t[i], NULL);
}
