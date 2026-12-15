#!/usr/bin/env bash
# Live demo of the project's unique features, one step at a time (press Enter between steps).
#   bash bench/demo_features.sh            (interactive, for the viva)
#   NONINTERACTIVE=1 bash bench/demo_features.sh   (no pauses)
cd "$(dirname "$0")/.."
PORT=${PORT:-8080}; URL=http://127.0.0.1:$PORT
b=$(tput bold 2>/dev/null); n=$(tput sgr0 2>/dev/null)
pause(){ [ -n "$NONINTERACTIVE" ] || read -r -p "   [Enter to continue] " _; echo; }
step(){ echo; echo "${b}== $1${n}"; echo "   $2"; }
stat(){ curl -s $URL/__stats | python3 -c "import sys,json;s=json.load(sys.stdin);print('   stats:',{k:s[k] for k in $1})"; }
cleanup(){ kill $SRV 2>/dev/null; wait $SRV 2>/dev/null; rm -f www/demo_new.html; }
trap cleanup EXIT

ulimit -n 65535 2>/dev/null
./bin/v6_hybrid -p $PORT -r www --procs 2 -t 2 --header-timeout 3 --idle-timeout 5 >/dev/null 2>&1 & SRV=$!
sleep 1

step "1. Multi-process x multi-thread design" "One master supervises 2 worker processes; each runs 2 threads (NLWP = threads)."
ps --forest -o pid,ppid,nlwp,cmd --ppid $SRV -p $SRV 2>/dev/null | sed 's/^/   /'
pause

step "2. Fault tolerance: kill a worker, the master respawns it" "kill -9 one worker process while the server is running."
W=$(pgrep -P $SRV | head -1); echo "   killing worker pid $W"; kill -9 $W; sleep 1.2
ps --forest -o pid,ppid,nlwp,cmd --ppid $SRV 2>/dev/null | sed 's/^/   /'
echo "   request after the crash: HTTP $(curl -s -o /dev/null -w '%{http_code}' $URL/1k.html)"
stat "['respawns']"
pause

step "3. Slow-client protection (slowloris)" "A client sends half a request and stops. The server must close it after the 3 s header timeout."
exec 3<>/dev/tcp/127.0.0.1/$PORT
printf 'GET /1k.html HT' >&3
t0=$(date +%s.%N); read -r -t 10 -N 1 <&3; t1=$(date +%s.%N); exec 3<&- 3>&-
printf '   connection closed by server after %.1f s\n' "$(echo "$t1 - $t0" | bc -l 2>/dev/null || python3 -c "print($t1-$t0)")"
sleep 0.7; stat "['timeouts']"
pause

step "4. Hot reload with SIGHUP (no manual restart)" "Add a new file, show it is 404, send SIGHUP, show it is now served."
echo '<html>hot reload works</html>' > www/demo_new.html
echo "   before reload: HTTP $(curl -s -o /dev/null -w '%{http_code}' $URL/demo_new.html)"
kill -HUP $SRV; sleep 1.5
echo "   after  reload: HTTP $(curl -s -o /dev/null -w '%{http_code}' $URL/demo_new.html)"
rm -f www/demo_new.html; kill -HUP $SRV; sleep 1.2
pause

step "5. Kernel-level cost per request (no strace/perf needed)" "3 s of keep-alive load; syscalls and context switches per request from the server's own counters."
curl -s $URL/__stats > /tmp/_s0.json
./bin/loadgen -c 64 -d 3 -k -u /1k.html -p $PORT | awk -F, '{printf "   load: %.0f requests/s, p99 %.1f ms, errors %s\n",$6,$10,$5}'
sleep 0.8; curl -s $URL/__stats > /tmp/_s1.json
python3 - <<'PY'
import json
a=json.load(open('/tmp/_s0.json')); b=json.load(open('/tmp/_s1.json'))
n=b['requests']-a['requests']; sc={k:(b['syscalls'][k]-a['syscalls'][k])/n for k in b['syscalls']}
print(f"   requests: {n}\n   syscalls per request: {sum(sc.values()):.2f}  ->  " + ", ".join(f"{k}={v:.2f}" for k,v in sc.items()))
print("   context switches per request: voluntary %.2f, involuntary %.2f" % tuple((b['ctx_switches'][k]-a['ctx_switches'][k])/n for k in ('voluntary','involuntary')))
PY
pause

step "6. Measured optimization (from your benchmark runs)" "Each optimization added on its own; speed-up over the v4 baseline."
if [ -f results/ablation_summary.csv ]; then
  python3 -c "
import csv
for r in csv.DictReader(open('results/ablation_summary.csv')):
    print('   %-18s %9.0f req/s   x%s' % (r['step'], float(r['rps_mean']), r['speedup_vs_baseline']))"
else echo "   (run: make ablation && make report  to generate results/ablation_summary.csv)"; fi
echo; echo "${b}Done.${n} Dashboard: make demo, then open http://localhost:8080/dashboard.html"
