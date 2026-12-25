#!/bin/bash
# Times a function through its URL, one request after another, and prints the percentiles of five spans:
#   whole     what the caller waits for, as curl has it
#   disk      the copy of the function's disk; 0 when a fork was waiting
#   start     the machine's start from the point; 0 when a fork was waiting
#   init      the start of its program, when that is in the fork; 0 when a fork was waiting
#   function  from the event's arrival in the machine to the function's answer
# usage: bench/run.sh NAME [REQUESTS] [PAUSE_SECONDS]     MAYFLY=http://127.0.0.1:9000
set -euo pipefail
name=$1 requests=${2:-30} pause=${3:-0} base=${MAYFLY:-http://127.0.0.1:9000}
out=$(mktemp); trap 'rm -f "$out"' EXIT
for _ in $(seq "$requests"); do
    curl -sS --noproxy '*' -o /dev/null "$base/_/$name/" \
        -w '%{http_code} %{time_total} %header{x-mayfly-disk-us} %header{x-mayfly-start-us} %header{x-mayfly-init-us} %header{x-mayfly-function-us}\n' >> "$out"
    sleep "$pause"
done
bad=$(awk '$1 != 200' "$out" | wc -l)
printf '%s: %s requests, %s failed\n%-10s %9s %9s %9s\n' "$name" "$requests" "$bad" ms p50 p90 max
span() { # NAME FIELD DIVISOR
    awk -v f="$2" -v d="$3" '$1 == 200 { print $f / d }' "$out" | sort -n |
        awk -v n="$1" '{ v[NR] = $1 } END { if (NR) printf "%-10s %9.1f %9.1f %9.1f\n", n, v[int((NR + 1) / 2)], v[int(NR * .9 + .999)], v[NR] }'
}
span whole 2 0.001
span disk 3 1000
span start 4 1000
span init 5 1000
span function 6 1000
