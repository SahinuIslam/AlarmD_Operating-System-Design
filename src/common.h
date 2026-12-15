/*
 * common.h - code shared by every server version (v1..v5).
 *
 * Keeping HTTP parsing, path handling and the static-file cache in ONE place
 * guarantees that all versions serve identical content with identical
 * semantics, so benchmark differences come from the concurrency / I/O model
 * and not from accidental differences in request handling.
 */
#ifndef COMMON_H
#define COMMON_H

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <stddef.h>
#include <sys/types.h>

#define REQ_MAX 4096

/* ---------------------------------------------------------------- options */
typedef struct {
    int port;
    int threads;           /* pool size (v3) / worker threads (v4, v5)        */
    int backlog;           /* listen() backlog                                */
    const char *root;      /* document root                                   */

    /* Tunables used by the epoll engine (v4 / v5). 0 = off, 1 = on.        */
    int keepalive;         /* honour HTTP keep-alive                          */
    int use_sendfile;      /* sendfile() instead of pread()+send()            */
    int use_writev;        /* header+body in one writev() (cache path)        */
    int use_cache;         /* preload files + prebuilt headers into RAM       */
    int use_reuseport;     /* one SO_REUSEPORT listener per worker            */
    int use_affinity;      /* pin worker i to the i-th allowed CPU            */
    int use_nodelay;       /* TCP_NODELAY on the listener (inherited)         */
    int use_defer_accept;  /* TCP_DEFER_ACCEPT on the listener                */

    /* v6 (hybrid) settings; 0 = auto / default.                            */
    int procs;             /* worker PROCESSES (each has `threads` threads)   */
    int idle_timeout;      /* s: keep-alive connection waiting for a request  */
    int header_timeout;    /* s: no progress receiving a request / sending    */
    int cache_max;         /* bytes: files <= this are held in RAM, larger    */
                           /*        ones keep an open fd for sendfile()      */
    int stats_interval;    /* s: master prints a stats line (0 = off)         */
} opts_t;

/* Parse argv into *o (which must already hold the defaults). Exits on error. */
void opts_parse(opts_t *o, int argc, char **argv);
void opts_print(const opts_t *o, const char *name);

/* ------------------------------------------------------------- networking */
/* Dual-stack (IPv6 + IPv4-mapped) listener; falls back to IPv4-only when the
 * host has no IPv6. */
int  make_listener(const opts_t *o, int nonblock, int reuseport);
extern int g_listen_family;   /* AF_INET6 or AF_INET: what make_listener() really bound */
void install_signals(void);            /* ignore SIGPIPE */

/* ------------------------------------------------------------------- HTTP */
typedef struct {
    int head;              /* 1 for HEAD, 0 for GET                           */
    int http11;
    int keepalive;         /* what the client asked for                       */
    char path[1024];       /* raw request target without ?query               */
} req_t;

/* buf must be NUL terminated and contain "\r\n\r\n". Returns 0 or an HTTP
 * error status (400 / 405). */
int  parse_request(const char *buf, req_t *r);

/* Normalise "/" -> "/index.html", reject "..". Returns 0 or 400/403. */
int  normalize_url(const char *urlpath, char *out, size_t cap);
/* root + normalised url -> filesystem path. Returns 0 or 400. */
int  fs_path(const opts_t *o, const char *norm, char *out, size_t cap);

const char *status_text(int status);
const char *mime_for(const char *path);
size_t build_header(char *out, size_t cap, int status, const char *ctype,
                    size_t clen, int keepalive);
/* Complete error response (header + tiny body) in out. Always Connection:close */
size_t build_error(char *out, size_t cap, int status);

/* ------------------------------------------- blocking handler (v1, v2, v3) */
/* Reads one request from fd, serves it with read()/write(), Connection: close.
 * Does NOT close fd. */
void blocking_serve(int fd, const opts_t *o);

/* ------------------------------------------------------------ file cache  */
typedef struct {
    char name[512];        /* normalised url path, e.g. "/1k.html"            */
    char *data;            /* NULL for big files (use fd + sendfile)          */
    int fd;                /* open fd for big files, -1 otherwise             */
    size_t size;
    char hdr_ka[256];  size_t hdr_ka_len;   /* prebuilt Connection: keep-alive */
    char hdr_cl[256];  size_t hdr_cl_len;   /* prebuilt Connection: close      */
} cache_entry_t;

int  cache_init(const opts_t *o);               /* returns #files cached      */
const cache_entry_t *cache_lookup(const char *norm_url);   /* O(1) hash lookup */
void cache_free(void);                                     /* for reload       */

#endif
