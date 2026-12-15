#!/usr/bin/env bash
# Process x thread topology scan for v6_hybrid (keep-alive, small file).
# Answers: how does throughput scale with workers, and is it better to use
# more processes or more threads? Output: results/scaling.csv
cd "$(dirname "$0")/.."
DUR=${DUR:-5}; RUNS=${RUNS:-3}; C=${C:-128}; FILE=${FILE:-1k.html}; PORT=${PORT:-18083}
TOPOS=${TOPOS:-"1x1 1x2 1x4 2x1 2x2 4x1 2x4 4x2 1x8 8x1"}
OUT=results/scaling.csv
ulimit -n 65535 2>/dev/null
mkdir -p results
N=$(nproc); SRV=""; CLI=""; H=$N
if [ "$N" -ge 4 ] && command -v taskset >/dev/null; then
  H=$((N/2)); SRV="taskset -c 0-$((H-1))"; CLI="taskset -c $H-$((N-1))"
else
  echo "NOTE: only $N CPU(s): server and load generator share cores, so absolute numbers and scaling"
  echo "      are limited. Use a machine with >= 4 cores (8 is better) for the final report."
fi
echo "procs,threads,total_workers,run,requests,errors,rps,mbps,avg_ms,p50_ms,p99_ms" > $OUT
for t in $TOPOS; do
  P=${t%x*}; T=${t#*x}; TOT=$((P*T))
  [ $TOT -gt $((2*H)) ] && { echo "skip ${P}x${T} (more than 2x the $H server cores)"; continue; }
  $SRV ./bin/v6_hybrid -p $PORT -r www --procs $P -t $T >/dev/null 2>&1 & pid=$!
  sleep 0.7
  $CLI ./bin/loadgen -c 8 -d 1 -k -u /$FILE -p $PORT >/dev/null
  for r in $(seq 1 $RUNS); do
    line=$($CLI ./bin/loadgen -c $C -d $DUR -k -u /$FILE -p $PORT)
    echo "$P,$T,$TOT,$r,$(echo "$line" | cut -d, -f4-)" >> $OUT
    echo "procs=$P threads=$T run=$r -> $(echo "$line" | cut -d, -f4-)"
  done
  kill $pid 2>/dev/null; wait $pid 2>/dev/null; sleep 0.5
done
echo "wrote $OUT"
