#!/usr/bin/env bash
# Correctness tests: every version must pass the same checks.
cd "$(dirname "$0")/.."
PORT=18080; FAIL=0
VERSIONS="v1_fork v2_thread v3_pool v4_epoll v5_optimized"
ok(){ echo "  PASS $1"; }; bad(){ echo "  FAIL $1"; FAIL=1; }
for v in $VERSIONS; do
  echo "== $v"
  ./bin/$v -p $PORT -r www -t 4 >/dev/null 2>&1 & PID=$!
  sleep 0.5
  for f in 1k.html 100k.html 1m.bin; do
    a=$(curl -s http://127.0.0.1:$PORT/$f | sha256sum); b=$(sha256sum < www/$f)
    [ "$a" = "$b" ] && ok "hash $f" || bad "hash $f"
  done
  [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:$PORT/)" = 200 ] && ok "GET / -> index" || bad "GET /"
  [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:$PORT/nope)" = 404 ] && ok "404" || bad "404"
  [ "$(curl -s --path-as-is -o /dev/null -w '%{http_code}' http://127.0.0.1:$PORT/../Makefile)" = 403 ] && ok "403 traversal" || bad "403 traversal"
  [ "$(curl -s -X POST -o /dev/null -w '%{http_code}' http://127.0.0.1:$PORT/1k.html)" = 405 ] && ok "405 POST" || bad "405 POST"
  [ "$(curl -s -I http://127.0.0.1:$PORT/1k.html | grep -ci 'content-length: 1031')" = 1 ] && ok "HEAD" || bad "HEAD"
  # partial request then disconnect must not kill the server
  printf 'GET /1k.html HT' | timeout 1 nc -q0 127.0.0.1 $PORT >/dev/null 2>&1 || true
  # client that disconnects mid-download of 1 MB
  curl -s -m 0.01 http://127.0.0.1:$PORT/1m.bin >/dev/null 2>&1 || true
  sleep 0.2
  [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:$PORT/1k.html)" = 200 ] && ok "survives abusive clients" || bad "survives abusive clients"
  # concurrency smoke test
  R=$(./bin/loadgen -c 32 -d 2 -u /100k.html -p $PORT)
  echo "$R" | awk -F, '{exit !($4>0 && $5==0)}' && ok "load 32 conns, 0 errors ($R)" || bad "load errors ($R)"
  if kill -0 $PID 2>/dev/null; then ok "server still alive"; else bad "server crashed"; fi
  Z=$(ps -eo stat,comm | awk -v c="$v" '$1 ~ /^Z/ && $2==c' | wc -l)
  [ "$Z" = 0 ] && ok "no zombies" || bad "zombies: $Z"
  pkill -P $$ -f "bin/$v" 2>/dev/null; kill $PID 2>/dev/null; wait $PID 2>/dev/null; sleep 0.3
done
[ $FAIL = 0 ] && echo "ALL TESTS PASSED" || { echo "SOME TESTS FAILED"; exit 1; }
