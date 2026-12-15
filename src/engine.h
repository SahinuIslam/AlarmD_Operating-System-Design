#ifndef ENGINE_H
#define ENGINE_H
#include "common.h"

/* Event-driven engine shared by v4 and v5: N worker threads, each with its own
 * epoll instance, non-blocking sockets, edge-triggered. Behaviour is selected
 * by the feature switches in opts_t. Never returns. */
void engine_run(const opts_t *o, const char *name);

#endif
