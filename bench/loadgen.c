/* loadgen.c - tiny HTTP load generator (no dependencies; wrk/ab also work).
 * One blocking thread per connection. Usage:
 *   loadgen -c CONNS -d SECONDS -u /1k.html [-p 8080] [-k]   (-k = keep-alive)
 * Prints one CSV line: conns,keepalive,url,requests,errors,rps,mbps,avg_ms,p50_ms,p99_ms
 */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <time.h>
#include <unistd.h>

#define NB 100000                    /* 100 us buckets -> 10 s range */
static int port = 8080, conns = 10, secs = 5, ka = 0;
static const char *url = "/";
static volatile int stop;

typedef struct { unsigned long req, err, bytes, sum_us; unsigned *hist; } stat_t;

static double now(void) {
    struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec + t.tv_nsec / 1e9;
}

static int dial(void) {
    int s = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in a = {0};
    a.sin_family = AF_INET; a.sin_port = htons(port);
    inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
    struct timeval tv = {5, 0};
    setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    if (connect(s, (struct sockaddr *)&a, sizeof a) < 0) { close(s); return -1; }
    return s;
}

/* returns body bytes (>=0) or -1 on error; sets *closed if server closes */
static long one_request(int s, const char *req, size_t rl, int *closed) {
    if (send(s, req, rl, MSG_NOSIGNAL) != (ssize_t)rl) return -1;
    char buf[65536]; size_t n = 0; char *he = NULL;
    while (!he) {
        ssize_t r = recv(s, buf + n, sizeof buf - 1 - n, 0);
        if (r <= 0) return -1;
        n += (size_t)r; buf[n] = 0;
        he = strstr(buf, "\r\n\r\n");
        if (!he && n >= sizeof buf - 1) return -1;
    }
    if (strncmp(buf, "HTTP/1.1 200", 12)) return -1;
    char *cl = strcasestr(buf, "content-length:");
    if (!cl || cl > he) return -1;
    long len = atol(cl + 15);
    char *cn = strcasestr(buf, "connection:");
    *closed = (cn && cn < he && strncasecmp(cn + 11, " close", 6) == 0);
    long have = (long)(n - (size_t)(he + 4 - buf));
    long total = have;
    while (total < len) {
        ssize_t r = recv(s, buf, sizeof buf, 0);
        if (r <= 0) return -1;
        total += r;
    }
    return total == len ? len : -1;
}

static void *run(void *arg) {
    stat_t *st = arg;
    char req[256];
    size_t rl = (size_t)snprintf(req, sizeof req,
        "GET %s HTTP/1.1\r\nHost: localhost\r\nConnection: %s\r\n\r\n",
        url, ka ? "keep-alive" : "close");
    int s = -1;
    while (!stop) {
        double t0 = now();
        if (s < 0 && (s = dial()) < 0) { st->err++; usleep(1000); continue; }
        int closed = 0;
        long b = one_request(s, req, rl, &closed);
        double dt = now() - t0;
        if (b < 0) { st->err++; close(s); s = -1; continue; }
        unsigned us = (unsigned)(dt * 1e6);
        st->req++; st->bytes += (unsigned long)b; st->sum_us += us;
        unsigned bk = us / 100; if (bk >= NB) bk = NB - 1;
        st->hist[bk]++;
        if (!ka || closed) { close(s); s = -1; }
    }
    if (s >= 0) close(s);
    return NULL;
}

static double pct(const unsigned *h, unsigned long total, double p) {
    unsigned long need = (unsigned long)(total * p), acc = 0;
    for (int i = 0; i < NB; i++) { acc += h[i]; if (acc >= need && acc) return (i + 1) * 0.1; }
    return 0;
}

int main(int argc, char **argv) {
    int c;
    while ((c = getopt(argc, argv, "c:d:u:p:k")) != -1) {
        if (c == 'c') conns = atoi(optarg);
        else if (c == 'd') secs = atoi(optarg);
        else if (c == 'u') url = optarg;
        else if (c == 'p') port = atoi(optarg);
        else if (c == 'k') ka = 1;
        else return 2;
    }
    signal(SIGPIPE, SIG_IGN);
    pthread_t *t = calloc((size_t)conns, sizeof *t);
    stat_t *st = calloc((size_t)conns, sizeof *st);
    pthread_attr_t at; pthread_attr_init(&at);
    pthread_attr_setstacksize(&at, 192 * 1024);
    for (int i = 0; i < conns; i++) {
        st[i].hist = calloc(NB, sizeof(unsigned));
        pthread_create(&t[i], &at, run, &st[i]);
    }
    double t0 = now();
    sleep((unsigned)secs);
    stop = 1;
    for (int i = 0; i < conns; i++) pthread_join(t[i], NULL);
    double el = now() - t0;
    unsigned *h = calloc(NB, sizeof *h);
    unsigned long req = 0, err = 0, bytes = 0, sum = 0;
    for (int i = 0; i < conns; i++) {
        req += st[i].req; err += st[i].err; bytes += st[i].bytes; sum += st[i].sum_us;
        for (int j = 0; j < NB; j++) h[j] += st[i].hist[j];
    }
    printf("%d,%d,%s,%lu,%lu,%.1f,%.2f,%.3f,%.2f,%.2f\n", conns, ka, url, req, err,
           req / el, bytes / el / 1048576.0, req ? sum / 1000.0 / req : 0,
           pct(h, req, 0.50), pct(h, req, 0.99));
    return 0;
}
