#!/usr/bin/env bash
# Start v6_hybrid with the dashboard and keep generating varied traffic so the
# live charts move. Open  http://localhost:8080/dashboard.html  in your browser.
cd "$(dirname "$0")/.."
PORT=${PORT:-8080}
mkdir -p www/results
cp results/*.csv www/results/ 2>/dev/null      # lets the dashboard's "Benchmark results" tab find your CSVs
ulimit -n 65535 2>/dev/null
./bin/v6_hybrid -p $PORT -r www "$@" &
SRV=$!
sleep 1
cleanup(){ kill $LG 2>/dev/null; kill $SRV 2>/dev/null; wait 2>/dev/null; echo; echo "demo stopped"; exit 0; }
trap cleanup INT TERM
echo
echo ">>> Open  http://localhost:$PORT/dashboard.html   (Ctrl+C here to stop)"
echo
while true; do                                   # varied load: size / concurrency / keep-alive
  for spec in "32 -k /1k.html" "128 -k /1k.html" "64 -k /100k.html" "16 -k /1m.bin" "64  /1k.html" "256 -k /1k.html"; do
    set -- $spec; c=$1; shift
    ./bin/loadgen -c $c -d 8 "$@" -p $PORT >/dev/null &
    LG=$!; wait $LG
  done
done
