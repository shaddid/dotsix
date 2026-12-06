#!/bin/sh
# Transport benchmark matrix (plan section 9.1). Appends one JSON line per run
# to $OUT and prints each run's summary. Usage: matrix.sh BIN OUT [SECONDS]
set -eu
BIN=$1
OUT=$2
SECONDS_PER_RUN=${3:-15}
run() { "$BIN" run --seconds "$SECONDS_PER_RUN" --out "$OUT" --client-threads 8 "$@"; }
for n in 512 1024 2048; do
  run --backend gns --clients "$n"
  run --backend quinn --clients "$n" --endpoints 1
  run --backend quinn --clients "$n" --endpoints 4
done
for backend in gns quinn; do
  run --backend "$backend" --clients 256 --loss 0.02 --delay-ms 25 --jitter-ms 5
  run --backend "$backend" --clients 256 --loss 0.05 --delay-ms 50 --jitter-ms 10
done
