#include "common.h"

#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <getopt.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>

/* ---------------------------------------------------------------- options */
static void usage(const char *prog) {
    fprintf(stderr,
        "usage: %s [options]\n"
        "  -p, --port N          listen port (default 8080)\n"
        "  -t, --threads N       pool / worker threads\n"
        "  -r, --root DIR        document root (default www)\n"
        "  -b, --backlog N       listen backlog\n"
        "  --keepalive 0|1  --sendfile 0|1  --writev 0|1  --cache 0|1\n"
        "  --reuseport 0|1  --affinity 0|1  --nodelay 0|1  --defer-accept 0|1\n"
        "      (feature switches; only the epoll versions v4/v5/v6 use them)\n"
        "  v6_hybrid only:\n"
        "  -P, --procs N         worker processes (threads = -t per process; 0 = auto)\n"
        "  --idle-timeout S      close idle keep-alive connections after S seconds (10)\n"
        "  --header-timeout S    close connections making no progress for S seconds (5)\n"
        "  --cache-max BYTES     files up to this size are cached in RAM (262144)\n"
        "  --stats-interval S    master prints aggregated stats every S seconds\n",
        prog);
}

void opts_parse(opts_t *o, int argc, char **argv) {
    static const struct option lo[] = {
        {"port", 1, 0, 'p'},       {"threads", 1, 0, 't'},
        {"root", 1, 0, 'r'},       {"backlog", 1, 0, 'b'},
        {"help", 0, 0, 'h'},
        {"keepalive", 1, 0, 1000}, {"sendfile", 1, 0, 1001},
        {"writev", 1, 0, 1002},    {"cache", 1, 0, 1003},
        {"reuseport", 1, 0, 1004}, {"affinity", 1, 0, 1005},
        {"nodelay", 1, 0, 1006},   {"defer-accept", 1, 0, 1007},
        {"procs", 1, 0, 'P'},      {"idle-timeout", 1, 0, 1008},
        {"header-timeout", 1, 0, 1009}, {"cache-max", 1, 0, 1010},
        {"stats-interval", 1, 0, 1011},
        {0, 0, 0, 0}};
    int c;
    while ((c = getopt_long(argc, argv, "p:t:r:b:P:h", lo, NULL)) != -1) {
        switch (c) {
        case 'p': o->port = atoi(optarg); break;
        case 't': o->threads = atoi(optarg); break;
        case 'r': o->root = optarg; break;
        case 'b': o->backlog = atoi(optarg); break;
        case 1000: o->keepalive = atoi(optarg); break;
        case 1001: o->use_sendfile = atoi(optarg); break;
        case 1002: o->use_writev = atoi(optarg); break;
        case 1003: o->use_cache = atoi(optarg); break;
        case 1004: o->use_reuseport = atoi(optarg); break;
        case 1005: o->use_affinity = atoi(optarg); break;
        case 1006: o->use_nodelay = atoi(optarg); break;
        case 1007: o->use_defer_accept = atoi(optarg); break;
        case 'P': o->procs = atoi(optarg); break;
        case 1008: o->idle_timeout = atoi(optarg); break;
        case 1009: o->header_timeout = atoi(optarg); break;
        case 1010: o->cache_max = atoi(optarg); break;
        case 1011: o->stats_interval = atoi(optarg); break;
        default: usage(argv[0]); exit(c == 'h' ? 0 : 2);
        }
    }
    if (o->threads < 0) o->threads = 0;      /* 0 = auto (v6) */
    if (o->threads > 256) o->threads = 256;
    if (o->procs < 0) o->procs = 0;
    if (o->procs > 64) o->procs = 64;
}

void opts_print(const opts_t *o, const char *name) {
    printf("%s listening on :%d root=%s threads=%d backlog=%d "
           "[keepalive=%d sendfile=%d writev=%d cache=%d reuseport=%d "
           "affinity=%d nodelay=%d defer_accept=%d]\n",
           name, o->port, o->root, o->threads, o->backlog, o->keepalive,
           o->use_sendfile, o->use_writev, o->use_cache, o->use_reuseport,
           o->use_affinity, o->use_nodelay, o->use_defer_accept);
    fflush(stdout);
}

/* ------------------------------------------------------------- networking */
void install_signals(void) { signal(SIGPIPE, SIG_IGN); }

int g_listen_family;

int make_listener(const opts_t *o, int nonblock, int reuseport) {
    int flags = SOCK_STREAM | SOCK_CLOEXEC | (nonblock ? SOCK_NONBLOCK : 0);
    for (int fam = AF_INET6; ; fam = AF_INET) {
        int s = socket(fam, flags, 0);
        if (s < 0) {
            if (fam == AF_INET6) continue;           /* no IPv6 support: try IPv4 */
            perror("socket"); exit(1);
        }
        int on = 1;
        setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &on, sizeof on);
        if (reuseport && setsockopt(s, SOL_SOCKET, SO_REUSEPORT, &on, sizeof on) < 0)
            perror("SO_REUSEPORT");
        if (o->use_nodelay) setsockopt(s, IPPROTO_TCP, TCP_NODELAY, &on, sizeof on);
        if (o->use_defer_accept) {
            int secs = 1;
            setsockopt(s, IPPROTO_TCP, TCP_DEFER_ACCEPT, &secs, sizeof secs);
        }
        int rc;
        if (fam == AF_INET6) {
            int off = 0;                             /* accept IPv4 too (v4-mapped) */
            setsockopt(s, IPPROTO_IPV6, IPV6_V6ONLY, &off, sizeof off);
            struct sockaddr_in6 a;
            memset(&a, 0, sizeof a);
            a.sin6_family = AF_INET6;
            a.sin6_addr = in6addr_any;
            a.sin6_port = htons((unsigned short)o->port);
            rc = bind(s, (struct sockaddr *)&a, sizeof a);
            if (rc < 0 && errno == EADDRNOTAVAIL) { close(s); continue; }
        } else {
            struct sockaddr_in a;
            memset(&a, 0, sizeof a);
            a.sin_family = AF_INET;
            a.sin_addr.s_addr = htonl(INADDR_ANY);
            a.sin_port = htons((unsigned short)o->port);
            rc = bind(s, (struct sockaddr *)&a, sizeof a);
        }
        if (rc < 0) { perror("bind"); exit(1); }
        if (listen(s, o->backlog) < 0) { perror("listen"); exit(1); }
        g_listen_family = fam;
        return s;
    }
}

/* ------------------------------------------------------------------- HTTP */
const char *status_text(int s) {
    switch (s) {
    case 200: return "OK";
    case 400: return "Bad Request";
    case 403: return "Forbidden";
    case 404: return "Not Found";
    case 405: return "Method Not Allowed";
    default:  return "Error";
    }
}

const char *mime_for(const char *p) {
    const char *d = strrchr(p, '.');
    if (!d) return "application/octet-stream";
    if (!strcmp(d, ".html") || !strcmp(d, ".htm")) return "text/html";
    if (!strcmp(d, ".txt")) return "text/plain";
    if (!strcmp(d, ".css")) return "text/css";
    if (!strcmp(d, ".js")) return "application/javascript";
    if (!strcmp(d, ".png")) return "image/png";
    if (!strcmp(d, ".jpg") || !strcmp(d, ".jpeg")) return "image/jpeg";
    return "application/octet-stream";
}

size_t build_header(char *out, size_t cap, int status, const char *ctype,
                    size_t clen, int keepalive) {
    int n = snprintf(out, cap,
        "HTTP/1.1 %d %s\r\nServer: cse323\r\nContent-Type: %s\r\n"
        "Content-Length: %zu\r\nConnection: %s\r\n\r\n",
        status, status_text(status), ctype, clen,
        keepalive ? "keep-alive" : "close");
    return n < 0 ? 0 : (size_t)n;
}

size_t build_error(char *out, size_t cap, int status) {
    char body[64];
    int bl = snprintf(body, sizeof body, "%d %s\n", status, status_text(status));
    size_t h = build_header(out, cap, status, "text/plain", (size_t)bl, 0);
    if (h + (size_t)bl < cap) { memcpy(out + h, body, (size_t)bl); h += (size_t)bl; }
    return h;
}

int parse_request(const char *buf, req_t *r) {
    memset(r, 0, sizeof *r);
    const char *eol = strstr(buf, "\r\n");
    const char *sp1 = strchr(buf, ' ');
    if (!eol || !sp1 || sp1 > eol) return 400;

    size_t mlen = (size_t)(sp1 - buf);
    if (mlen == 3 && !strncmp(buf, "GET", 3)) r->head = 0;
    else if (mlen == 4 && !strncmp(buf, "HEAD", 4)) r->head = 1;
    else return 405;

    const char *t = sp1 + 1;
    const char *sp2 = memchr(t, ' ', (size_t)(eol - t));
    if (!sp2) return 400;
    size_t tl = (size_t)(sp2 - t);
    if (tl == 0 || tl >= sizeof r->path || t[0] != '/') return 400;
    memcpy(r->path, t, tl);
    r->path[tl] = 0;
    char *q = strpbrk(r->path, "?#");
    if (q) *q = 0;

    if (!strncmp(sp2 + 1, "HTTP/1.1", 8)) r->http11 = 1;
    else if (!strncmp(sp2 + 1, "HTTP/1.0", 8)) r->http11 = 0;
    else return 400;

    r->keepalive = r->http11;
    const char *h = strcasestr(eol, "\r\nconnection:");
    if (h) {
        h += 13;
        const char *e = strstr(h, "\r\n");
        size_t n = e ? (size_t)(e - h) : strlen(h);
        char tmp[64];
        if (n > sizeof tmp - 1) n = sizeof tmp - 1;
        for (size_t i = 0; i < n; i++) tmp[i] = (char)tolower((unsigned char)h[i]);
        tmp[n] = 0;
        if (strstr(tmp, "close")) r->keepalive = 0;
        else if (strstr(tmp, "keep-alive")) r->keepalive = 1;
    }
    return 0;
}

static int hexv(int ch) {
    if (ch >= '0' && ch <= '9') return ch - '0';
    if (ch >= 'a' && ch <= 'f') return ch - 'a' + 10;
    if (ch >= 'A' && ch <= 'F') return ch - 'A' + 10;
    return -1;
}

/* Percent-decode, reject NUL, reject any ".." path SEGMENT (so "a..b" is fine,
 * "/../x" and "/%2e%2e/x" are 403), map trailing "/" to index.html. */
int normalize_url(const char *in, char *out, size_t cap) {
    if (in[0] != '/') return 400;
    size_t n = 0;
    for (; *in; in++) {
        int ch = (unsigned char)*in;
        if (ch == '%') {
            int h = hexv((unsigned char)in[1]);
            int l = h >= 0 ? hexv((unsigned char)in[2]) : -1;
            if (h < 0 || l < 0) return 400;
            ch = h * 16 + l;
            if (ch == 0) return 400;
            in += 2;
        }
        if (ch == '\\') return 403;
        if (n + sizeof "index.html" + 1 >= cap) return 400;
        out[n++] = (char)ch;
    }
    out[n] = 0;
    for (const char *p = out; *p;) {
        if (*p == '/') { p++; continue; }
        const char *e = p;
        while (*e && *e != '/') e++;
        if (e - p == 2 && p[0] == '.' && p[1] == '.') return 403;
        p = e;
    }
    if (out[n - 1] == '/') strcpy(out + n, "index.html");
    return 0;
}

int fs_path(const opts_t *o, const char *norm, char *out, size_t cap) {
    int n = snprintf(out, cap, "%s%s", o->root, norm);
    return (n < 0 || (size_t)n >= cap) ? 400 : 0;
}

/* ------------------------------------------- blocking handler (v1, v2, v3) */
static int send_all(int fd, const char *p, size_t n) {
    while (n) {
        ssize_t w = send(fd, p, n, MSG_NOSIGNAL);
        if (w < 0) { if (errno == EINTR) continue; return -1; }
        p += w; n -= (size_t)w;
    }
    return 0;
}

void blocking_serve(int fd, const opts_t *o) {
    /* A slow / silent client must not pin a process or thread forever. */
    struct timeval tv = {5, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);

    char in[REQ_MAX], out[REQ_MAX];
    size_t n = 0;
    for (;;) {
        ssize_t r = read(fd, in + n, sizeof in - 1 - n);
        if (r < 0) { if (errno == EINTR) continue; return; }
        if (r == 0) return;
        n += (size_t)r;
        in[n] = 0;
        if (strstr(in, "\r\n\r\n")) break;
        if (n >= sizeof in - 1) {
            send_all(fd, out, build_error(out, sizeof out, 400));
            return;
        }
    }

    req_t rq;
    int st = parse_request(in, &rq);
    char norm[1100], path[2048];
    if (!st) st = normalize_url(rq.path, norm, sizeof norm);
    if (!st) st = fs_path(o, norm, path, sizeof path);
    if (st) { send_all(fd, out, build_error(out, sizeof out, st)); return; }

    int f = open(path, O_RDONLY | O_CLOEXEC);
    struct stat sb;
    if (f < 0 || fstat(f, &sb) < 0 || !S_ISREG(sb.st_mode)) {
        if (f >= 0) close(f);
        send_all(fd, out, build_error(out, sizeof out, 404));
        return;
    }
    size_t h = build_header(out, sizeof out, 200, mime_for(norm), (size_t)sb.st_size, 0);
    if (send_all(fd, out, h) == 0 && !rq.head) {
        char buf[16384];
        for (;;) {
            ssize_t r = read(f, buf, sizeof buf);
            if (r < 0 && errno == EINTR) continue;
            if (r <= 0) break;
            if (send_all(fd, buf, (size_t)r) < 0) break;
        }
    }
    close(f);
}

/* ------------------------------------------------------------ file cache  */
#define CACHE_MAX 2048
#define HSIZE 8192                    /* power of two, > 2 * CACHE_MAX */
static cache_entry_t *g_cache;
static int g_ncache;
static short *g_htab;                 /* open addressing: index+1, 0 = empty */
static size_t g_rootlen;
static size_t g_cache_max;

static unsigned fnv1a(const char *s) {
    unsigned h = 2166136261u;
    while (*s) { h ^= (unsigned char)*s++; h *= 16777619u; }
    return h;
}

static int cache_cb(const char *path, const struct stat *sb, int type, struct FTW *f) {
    (void)f;
    if (type != FTW_F || g_ncache >= CACHE_MAX) return 0;
    const char *rel = path + g_rootlen;
    if (*rel != '/' || strlen(rel) >= sizeof g_cache[0].name) return 0;
    size_t sz = (size_t)sb->st_size;
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) return 0;

    cache_entry_t *e = &g_cache[g_ncache];
    e->fd = -1; e->data = NULL;
    if (sz <= g_cache_max) {                      /* small: whole file in RAM */
        char *data = malloc(sz ? sz : 1);
        size_t got = 0;
        while (data && got < sz) {
            ssize_t r = read(fd, data + got, sz - got);
            if (r <= 0) break;
            got += (size_t)r;
        }
        close(fd);
        if (!data || got != sz) { free(data); return 0; }
        e->data = data;
    } else {                                      /* big: keep fd, use sendfile */
        e->fd = fd;
    }
    strcpy(e->name, rel);
    e->size = sz;
    e->hdr_ka_len = build_header(e->hdr_ka, sizeof e->hdr_ka, 200, mime_for(rel), sz, 1);
    e->hdr_cl_len = build_header(e->hdr_cl, sizeof e->hdr_cl, 200, mime_for(rel), sz, 0);
    unsigned i = fnv1a(rel) & (HSIZE - 1);
    while (g_htab[i]) i = (i + 1) & (HSIZE - 1);
    g_htab[i] = (short)(g_ncache + 1);
    g_ncache++;
    return 0;
}

int cache_init(const opts_t *o) {
    char root[1024];
    strncpy(root, o->root, sizeof root - 1);
    root[sizeof root - 1] = 0;
    size_t l = strlen(root);
    while (l > 1 && root[l - 1] == '/') root[--l] = 0;
    g_rootlen = l;
    g_cache_max = o->cache_max > 0 ? (size_t)o->cache_max : (size_t)64 << 20;
    g_cache = calloc(CACHE_MAX, sizeof *g_cache);
    g_htab = calloc(HSIZE, sizeof *g_htab);
    g_ncache = 0;
    nftw(root, cache_cb, 16, FTW_PHYS);
    return g_ncache;
}

const cache_entry_t *cache_lookup(const char *norm_url) {
    for (unsigned i = fnv1a(norm_url) & (HSIZE - 1); g_htab[i]; i = (i + 1) & (HSIZE - 1)) {
        const cache_entry_t *e = &g_cache[g_htab[i] - 1];
        if (!strcmp(e->name, norm_url)) return e;
    }
    return NULL;
}

void cache_free(void) {
    for (int i = 0; i < g_ncache; i++) {
        free(g_cache[i].data);
        if (g_cache[i].fd >= 0) close(g_cache[i].fd);
    }
    free(g_cache); free(g_htab);
    g_cache = NULL; g_htab = NULL; g_ncache = 0;
}
