/* v1: one PROCESS per connection (fork). The slowest baseline. */
#include "common.h"
#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

static void reap(int sig) {          /* avoid zombies */
    (void)sig;
    int saved = errno;
    while (waitpid(-1, NULL, WNOHANG) > 0) {}
    errno = saved;
}

int main(int argc, char **argv) {
    opts_t o = {.port = 8080, .threads = 1, .backlog = 1024, .root = "www"};
    opts_parse(&o, argc, argv);
    install_signals();
    struct sigaction sa = {0};
    sa.sa_handler = reap;
    sa.sa_flags = SA_RESTART | SA_NOCLDSTOP;
    sigaction(SIGCHLD, &sa, NULL);

    int ls = make_listener(&o, 0, 0);
    opts_print(&o, "v1_fork");
    for (;;) {
        int c = accept(ls, NULL, NULL);
        if (c < 0) continue;
        pid_t pid = fork();
        if (pid == 0) {              /* child */
            close(ls);
            blocking_serve(c, &o);
            close(c);
            _exit(0);
        }
        close(c);                    /* parent (also on fork failure) */
    }
}
