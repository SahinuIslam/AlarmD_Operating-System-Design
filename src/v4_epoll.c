/* v4: epoll + worker threads. Plain: Connection: close, open+read per request,
 * shared listener. All v5 optimisations are OFF by default but can be toggled. */
#include "engine.h"
int main(int argc, char **argv) {
    opts_t o = {.port = 8080, .threads = 4, .backlog = 1024, .root = "www"};
    opts_parse(&o, argc, argv);
    engine_run(&o, "v4_epoll");
    return 0;
}
