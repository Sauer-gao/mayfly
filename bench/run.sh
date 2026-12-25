#!/bin/bash
# Times functions through their URLs and prints the percentiles of five spans for each:
#   whole     what the caller waits for, as curl has it
#   disk      the copy of the function's disk; 0 when a fork was waiting
#   start     the machine's start from the point; 0 when a fork was waiting, the wait for one when it was coming
#   init      the start of its program, when that is in the fork; 0 when a fork was waiting
#   function  from the event's arrival in the machine to the function's answer
# and the first of them for every request, in the order they came.
# The functions take turns, one request at a time, so whatever else the computer does falls on all of them alike.
# usage: bench/run.sh ROUNDS PAUSE_SECONDS NAME…     MAYFLY=http://127.0.0.1:9000
set -euo pipefail
rounds=$1 pause=$2 base=${MAYFLY:-http://127.0.0.1:9000}; shift 2
out=$(mktemp); trap 'rm -f "$out"' EXIT
for _ in $(seq "$rounds"); do
    for name; do
        curl -sS --noproxy '*' -o /dev/null "$base/_/$name/" -w "$name "'%{http_code} %{time_total} %header{x-mayfly-disk-us} %header{x-mayfly-start-us} %header{x-mayfly-init-us} %header{x-mayfly-function-us}\n' >> "$out"
        sleep "$pause"
    done
done
span() { # FUNCTION NAME FIELD DIVISOR
    awk -v of="$1" -v f="$3" -v d="$4" '$1 == of && $2 == 200 { print $f / d }' "$out" | sort -n |
        awk -v n="$2" '{ v[NR] = $1 } END { if (NR) printf "  %-10s %9.1f %9.1f %9.1f\n", n, v[int((NR + 1) / 2)], v[int(NR * .95 + .999)], v[NR] }'
}
printf '  %-10s %9s %9s %9s\n' ms p50 p95 max
for name; do
    echo "$name: $rounds requests, $(awk -v of="$name" '$1 == of && $2 != 200' "$out" | wc -l) failed"
    span "$name" whole 3 0.001
    span "$name" disk 4 1000
    span "$name" start 5 1000
    span "$name" init 6 1000
    span "$name" function 7 1000
    echo "  in order  $(awk -v of="$name" '$1 == of && $2 == 200 { printf " %.0f", $3 * 1000 }' "$out")"
done
