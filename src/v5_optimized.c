/* v5: v4 + every optimisation ON by default. Each can be switched off from the
 * command line (--sendfile 0 etc.) for the ablation study. */
#include "engine.h"
int main(int argc, char **argv) {
    opts_t o = {.port = 8080, .threads = 4, .backlog = 4096, .root = "www",
                .keepalive = 1, .use_sendfile = 1, .use_writev = 1, .use_cache = 1,
                .use_reuseport = 1, .use_affinity = 1, .use_nodelay = 1,
                .use_defer_accept = 0};
    opts_parse(&o, argc, argv);
    engine_run(&o, "v5_optimized");
    return 0;
}
