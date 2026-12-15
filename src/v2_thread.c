/* v2: one THREAD per connection (detached pthread). */
#include "common.h"
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <unistd.h>

static opts_t o = {.port = 8080, .threads = 1, .backlog = 1024, .root = "www"};

static void *serve(void *arg) {
    int c = (int)(long)arg;
    blocking_serve(c, &o);
    close(c);
    return NULL;
}

int main(int argc, char **argv) {
    opts_parse(&o, argc, argv);
    install_signals();
    int ls = make_listener(&o, 0, 0);
    opts_print(&o, "v2_thread");

    pthread_attr_t at;
    pthread_attr_init(&at);
    pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
    pthread_attr_setstacksize(&at, 128 * 1024);   /* handler uses < 40 KB */
    for (;;) {
        int c = accept(ls, NULL, NULL);
        if (c < 0) continue;
        pthread_t t;
        if (pthread_create(&t, &at, serve, (void *)(long)c) != 0) close(c);
    }
}
