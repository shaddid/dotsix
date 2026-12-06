#!/bin/sh
# Counts the server's system calls per backend (batched socket I/O, section
# 9.6). Needs strace and the SYS_PTRACE capability. Usage: syscalls.sh BIN [CLIENTS]
set -eu
BIN=$1
CLIENTS=${2:-512}
for backend in gns quinn; do
  strace -f -c -o "/tmp/strace-$backend.txt" \
    "$BIN" server --backend "$backend" --clients "$CLIENTS" --seconds 10 --endpoints 4 > /tmp/server.txt &
  sleep 2
  address=$(grep '^LISTENING' /tmp/server.txt | cut -d' ' -f2)
  cert=$(grep '^CERT' /tmp/server.txt | cut -d' ' -f2 || true)
  "$BIN" clients --backend "$backend" --clients "$CLIENTS" --seconds 10 --servers "$address" \
    ${cert:+--cert "$cert"} --threads 8 --per-endpoint 64 > /dev/null
  wait
  echo "== $backend"
  grep '^SERVER' /tmp/server.txt | sed 's/.*"window":\({[^}]*}\).*/window \1/'
  head -18 "/tmp/strace-$backend.txt"
done
