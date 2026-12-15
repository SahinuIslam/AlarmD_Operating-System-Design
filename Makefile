CC      ?= gcc
CFLAGS  ?= -O2 -g -Wall -Wextra -pthread
LDFLAGS ?= -pthread
BIN     := bin/v1_fork bin/v2_thread bin/v3_pool bin/v4_epoll bin/v5_optimized bin/v6_hybrid bin/alarmd

all: $(BIN) bin/loadgen www/1k.html

bin/%: src/%.c src/common.c src/common.h
	@mkdir -p bin
	$(CC) $(CFLAGS) -o $@ $< src/common.c $(LDFLAGS)

bin/v4_epoll bin/v5_optimized: src/engine.c src/engine.h
bin/v4_epoll: src/v4_epoll.c src/common.c src/engine.c src/common.h src/engine.h
	@mkdir -p bin
	$(CC) $(CFLAGS) -o $@ src/v4_epoll.c src/engine.c src/common.c $(LDFLAGS)
bin/v5_optimized: src/v5_optimized.c src/common.c src/engine.c src/common.h src/engine.h
	@mkdir -p bin
	$(CC) $(CFLAGS) -o $@ src/v5_optimized.c src/engine.c src/common.c $(LDFLAGS)

bin/v6_hybrid: src/v6_hybrid.c src/common.c src/common.h
	@mkdir -p bin
	$(CC) $(CFLAGS) -o $@ src/v6_hybrid.c src/common.c $(LDFLAGS)

bin/alarmd: src/alarmd.c
	@mkdir -p bin
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS)

# test content: 1 KB, 100 KB, 1 MB (deterministic)
www/1k.html:
	@mkdir -p www
	python3 -c "import sys;sys.stdout.write('<html>'+'a'*1018+'</html>')" > www/1k.html
	python3 -c "import sys;sys.stdout.write('<html>'+'b'*102394+'</html>')" > www/100k.html
	python3 -c "import sys;sys.stdout.write('c'*1048576)" > www/1m.bin
	cp www/1k.html www/index.html

test: all
	bash bench/test.sh
bench: all
	bash bench/run_bench.sh
ablation: all
	bash bench/ablation.sh
scaling: all
	bash bench/scaling.sh
syscalls: all
	python3 bench/syscalls_per_req.py
test6: all
	python3 bench/test_v6.py
report: all
	python3 bench/plot.py
demo: all
	bash bench/demo.sh
features: all
	bash bench/demo_features.sh
alarm-test: bin/alarmd
	python3 bench/test_alarmd.py
alarm-bench: bin/alarmd
	python3 bench/alarm_bench.py
	python3 bench/alarm_plot.py
wal-bench: bin/alarmd bin/postload
	python3 bench/wal_bench.py 4 16
bin/postload: bench/postload.c
	$(CC) -O2 -pthread -o $@ $<
scale-bench: bin/alarmd bin/postload
	python3 bench/scale_bench.py 4 32
alarm-tsan:
	gcc -g -O1 -fsanitize=thread -pthread -o /tmp/alarmd_tsan src/alarmd.c
	rm -f /tmp/tsan_rep*; ONLY=v2 ALARMD_BIN=/tmp/alarmd_tsan TSAN_OPTIONS="log_path=/tmp/tsan_rep" python3 bench/test_alarmd.py
	ONLY=mt ALARMD_BIN=/tmp/alarmd_tsan TSAN_OPTIONS="log_path=/tmp/tsan_rep" python3 bench/test_alarmd.py
	@! ls /tmp/tsan_rep* >/dev/null 2>&1 && echo "thread sanitizer: no data races"
alarm-asan:
	gcc -g -O1 -fsanitize=address,undefined -fno-omit-frame-pointer -pthread -o /tmp/alarmd_asan src/alarmd.c
	ALARMD_BIN=/tmp/alarmd_asan ALARMD_LOG=/tmp/asan.log python3 bench/test_alarmd.py
	@! grep -E "ERROR|runtime error" /tmp/asan.log && echo "sanitizers: clean"
docker:
	docker build -t alarmd .
alarm-demo: bin/alarmd
	bash bench/alarm_demo.sh
clean:
	rm -rf bin results/*.csv

.PHONY: scale-bench alarm-tsan wal-bench alarm-asan docker all test test6 bench ablation scaling syscalls report demo features alarm-test alarm-bench alarm-demo clean

bin/loadgen: bench/loadgen.c
	@mkdir -p bin
	$(CC) -O2 -Wall -Wextra -pthread -o $@ $<
