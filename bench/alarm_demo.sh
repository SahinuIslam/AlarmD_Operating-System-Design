#!/usr/bin/env bash
# Start four alarm servers (same alarms, different waiting strategy) and the comparison page.
cd "$(dirname "$0")/.."
PRELOAD=${PRELOAD:-100000}; RATE=${RATE:-50}
./bin/alarmd -p 8091 --engine naive   --tick-ms 1   --preload $PRELOAD --rate $RATE & P1=$!
./bin/alarmd -p 8092 --engine naive   --tick-ms 100 --preload $PRELOAD --rate $RATE & P2=$!
./bin/alarmd -p 8093 --engine heap                  --preload $PRELOAD --rate $RATE & P3=$!
./bin/alarmd -p 8094 --engine timerfd               --preload $PRELOAD --rate $RATE & P4=$!
trap 'kill $P1 $P2 $P3 $P4 2>/dev/null; wait 2>/dev/null; echo; echo stopped; exit 0' INT TERM
sleep 1
echo
echo ">>> Comparison page : http://localhost:8094/compare.html   (Ctrl+C here to stop)"
echo ">>> Alarm app        : http://localhost:8094/"
echo ">>> Each server holds $PRELOAD pending alarms and rings ~$RATE synthetic alarms/s."
wait
