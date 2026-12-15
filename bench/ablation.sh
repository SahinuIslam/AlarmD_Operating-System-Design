#!/usr/bin/env bash
# Ablation: start from v4 (everything off) and ADD one optimisation at a time,
# cumulatively, ending at v5. Output: results/ablation.csv
cd "$(dirname "$0")/.."
DUR=${DUR:-5}; RUNS=${RUNS:-3}; C=${C:-100}; FILE=${FILE:-1k.html}
THREADS=${THREADS:-$(nproc)}; PORT=${PORT:-18082}; OUT=results/ablation.csv
ulimit -n 65535 2>/dev/null
mkdir -p results
echo "step,flags,run,requests,errors,rps,mbps,avg_ms,p50_ms,p99_ms" > $OUT
N=$(nproc); SRV=""; CLI=""
if [ "$N" -ge 4 ]; then H=$((N/2)); SRV="taskset -c 0-$((H-1))"; CLI="taskset -c $H-$((N-1))"; [ $THREADS -gt $H ] && THREADS=$H; fi

# step name | server flags | loadgen keepalive (1/0)
STEPS=(
"0_baseline(v4)|--keepalive 0 --sendfile 0 --cache 0 --reuseport 0 --affinity 0 --nodelay 0|0"
"1_+sendfile|--keepalive 0 --sendfile 1 --cache 0 --reuseport 0 --affinity 0 --nodelay 0|0"
"2_+reuseport|--keepalive 0 --sendfile 1 --cache 0 --reuseport 1 --affinity 0 --nodelay 0|0"
"3_+keepalive|--keepalive 1 --sendfile 1 --cache 0 --reuseport 1 --affinity 0 --nodelay 0|1"
"4_+cache+writev|--keepalive 1 --sendfile 1 --cache 1 --writev 1 --reuseport 1 --affinity 0 --nodelay 0|1"
"5_+nodelay|--keepalive 1 --sendfile 1 --cache 1 --writev 1 --reuseport 1 --affinity 0 --nodelay 1|1"
"6_+affinity(v5)|--keepalive 1 --sendfile 1 --cache 1 --writev 1 --reuseport 1 --affinity 1 --nodelay 1|1"
)
for s in "${STEPS[@]}"; do
  IFS='|' read -r name flags ka <<< "$s"
  $SRV ./bin/v5_optimized -p $PORT -r www -t $THREADS $flags >/dev/null 2>&1 & pid=$!
  sleep 0.5
  kflag=""; [ "$ka" = 1 ] && kflag="-k"
  $CLI ./bin/loadgen -c 4 -d 1 -u /$FILE -p $PORT $kflag >/dev/null 2>&1
  for r in $(seq 1 $RUNS); do
    line=$($CLI ./bin/loadgen -c $C -d $DUR -u /$FILE -p $PORT $kflag)
    echo "$name,\"$flags\",$r,$(echo "$line" | cut -d, -f4-)" >> $OUT
    echo "$name run=$r -> $(echo "$line" | cut -d, -f4-)"
  done
  kill $pid 2>/dev/null; wait $pid 2>/dev/null; sleep 0.5
done
echo "wrote $OUT"
