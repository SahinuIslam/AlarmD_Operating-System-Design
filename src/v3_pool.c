/* v3: fixed THREAD POOL fed by a bounded queue (mutex + condition variables). */
#include "common.h"
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <unistd.h>

#define QSIZE 4096
static opts_t o = {.port = 8080, .threads = 8, .backlog = 1024, .root = "www"};
static int q[QSIZE], head, tail, count;
static pthread_mutex_t m = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t not_empty = PTHREAD_COND_INITIALIZER;
static pthread_cond_t not_full = PTHREAD_COND_INITIALIZER;

static void *worker(void *arg) {
    (void)arg;
    for (;;) {
        pthread_mutex_lock(&m);
        while (count == 0) pthread_cond_wait(&not_empty, &m);
        int fd = q[head];
        head = (head + 1) % QSIZE;
        count--;
        pthread_cond_signal(&not_full);
        pthread_mutex_unlock(&m);
        blocking_serve(fd, &o);
        close(fd);
    }
    return NULL;
}

int main(int argc, char **argv) {
    opts_parse(&o, argc, argv);
    install_signals();
    int ls = make_listener(&o, 0, 0);
    opts_print(&o, "v3_pool");
    for (int i = 0; i < o.threads; i++) {
        pthread_t t;
        pthread_create(&t, NULL, worker, NULL);
        pthread_detach(t);
    }
    for (;;) {
        int c = accept(ls, NULL, NULL);
        if (c < 0) continue;
        pthread_mutex_lock(&m);
        while (count == QSIZE) pthread_cond_wait(&not_full, &m);
        q[tail] = c;
        tail = (tail + 1) % QSIZE;
        count++;
        pthread_cond_signal(&not_empty);
        pthread_mutex_unlock(&m);
    }
}
