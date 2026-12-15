/* postload: closed-loop HTTP generator, one request per connection.  usage: postload PORT SECONDS CLIENTS [get]  (default: POST /api/alarms) */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>
static int port, secs, use_get; static double *lat[256]; static long cnt[256], errs[256];
static double now(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec + t.tv_nsec / 1e9; }
static void *w(void *a) {
    long id = (long)a; double end = now() + secs; size_t cap = 1 << 20; lat[id] = malloc(cap * sizeof(double));
    static const char rqp[] = "POST /api/alarms?in=86400&label=bench HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n";
    static const char rqg[] = "GET /api/health HTTP/1.1\r\nHost: x\r\n\r\n";
    const char *rq = use_get ? rqg : rqp; size_t rql = use_get ? sizeof rqg - 1 : sizeof rqp - 1;
    struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons(port)}; inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    char buf[1024];
    while (now() < end) {
        double t0 = now(); int s = socket(AF_INET, SOCK_STREAM, 0);
        if (connect(s, (void *)&sa, sizeof sa) < 0 || send(s, rq, rql, 0) < 0) { errs[id]++; close(s); continue; }
        ssize_t n, tot = 0; while ((n = read(s, buf, sizeof buf)) > 0) tot += n;
        close(s);
        if (tot < 12) errs[id]++;
        if ((size_t)cnt[id] < cap) lat[id][cnt[id]++] = (now() - t0) * 1000;
    }
    return NULL;
}
static int cmp(const void *a, const void *b) { double x = *(double *)a, y = *(double *)b; return x < y ? -1 : x > y; }
int main(int c, char **v) {
    port = atoi(v[1]); secs = atoi(v[2]); int n = atoi(v[3]); use_get = c > 4 && !strcmp(v[4], "get"); pthread_t t[256];
    for (long i = 0; i < n; i++) pthread_create(&t[i], 0, w, (void *)i);
    for (int i = 0; i < n; i++) pthread_join(t[i], 0);
    size_t tot = 0, e = 0; for (int i = 0; i < n; i++) { tot += cnt[i]; e += errs[i]; }
    double *all = malloc((tot + 1) * sizeof(double)); size_t k = 0;
    for (int i = 0; i < n; i++) for (long j = 0; j < cnt[i]; j++) all[k++] = lat[i][j];
    qsort(all, k, sizeof(double), cmp);
    printf("%.0f %.3f %.3f %zu\n", (double)tot / secs, k ? all[k / 2] : 0, k ? all[(size_t)(k * 0.99)] : 0, e);
    return 0;
}
