#!/usr/bin/env bash
# Benchmark all versions. Output: results/bench.csv (one row per run).
# Tunables (env): DUR=seconds per run  RUNS=repeats  CONCS="1 10 100"  FILES="1k.html 100k.html 1m.bin"
#                 THREADS=worker threads for v3/v4/v5   VERSIONS="..."
cd "$(dirname "$0")/.."
DUR=${DUR:-5}; RUNS=${RUNS:-3}; CONCS=${CONCS:-"1 10 100 500"}
FILES=${FILES:-"1k.html 100k.html 1m.bin"}; THREADS=${THREADS:-$(nproc)}
VERSIONS=${VERSIONS:-"v1_fork v2_thread v3_pool v4_epoll v5_optimized v6_hybrid"}
V6ARGS=${V6ARGS:-}   # e.g. V6ARGS="--procs 2 -t 2"; default = auto topology from allowed CPUs
PORT=${PORT:-18081}; OUT=${OUT:-results/bench.csv}
ulimit -n 65535 2>/dev/null || echo "warning: could not raise ulimit -n (needed for 500+ conns)"
mkdir -p results
echo "version,file,conns,keepalive,run,requests,errors,rps,mbps,avg_ms,p50_ms,p99_ms" > "$OUT"

# Pin server and load generator to different cores when there are enough cores.
N=$(nproc); SRV=""; CLI=""
if [ "$N" -ge 4 ] && command -v taskset >/dev/null; then
  H=$((N/2)); SRV="taskset -c 0-$((H-1))"; CLI="taskset -c $H-$((N-1))"
  [ "$THREADS" -gt "$H" ] && THREADS=$H
fi
echo "# cores=$N server_threads=$THREADS dur=${DUR}s runs=$RUNS pin='$SRV' / '$CLI'"

run_one() { # label binary ka extra...
  local label=$1 bin=$2 ka=$3; shift 3
  local targs="-t $THREADS"; [ "$bin" = v6_hybrid ] && targs="$V6ARGS"
  $SRV ./bin/$bin -p $PORT -r www $targs "$@" >/dev/null 2>&1 & local pid=$!
  sleep 0.5
  for f in $FILES; do
    $CLI ./bin/loadgen -c 4 -d 1 -u /$f -p $PORT ${ka:+-k} >/dev/null   # warm-up
    for c in $CONCS; do
      for r in $(seq 1 $RUNS); do
        line=$($CLI ./bin/loadgen -c $c -d $DUR -u /$f -p $PORT ${ka:+-k})
        # loadgen: conns,ka,url,req,err,rps,mbps,avg,p50,p99
        echo "$line" | awk -F, -v l="$label" -v f="$f" -v r=$r 'BEGIN{OFS=","}{print l,f,$1,$2,r,$4,$5,$6,$7,$8,$9,$10}' >> "$OUT"
        echo "  $label $f c=$c run=$r -> $(echo "$line" | cut -d, -f4-)"
      done
    done
  done
  kill $pid 2>/dev/null; wait $pid 2>/dev/null; sleep 0.5
}

for v in $VERSIONS; do
  echo "== $v"
  run_one "$v" "$v" ""
  [ "$v" = v5_optimized ] && run_one "v5_optimized+keepalive" v5_optimized 1
  [ "$v" = v6_hybrid ] && run_one "v6_hybrid+keepalive" v6_hybrid 1
done
echo "wrote $OUT"
