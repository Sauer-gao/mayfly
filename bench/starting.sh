#!/bin/bash
# How many machines to start at once: 8 requests at once to a function with no fork waiting, answered by a daemon that
# starts 1, 2, 4 or 8 of their machines at once. The settings take turns. It stops the daemon that ci/cluster.sh started
# and runs its own, so it is for the computers that script is for.
# usage: bench/starting.sh [ROUNDS]
set -euo pipefail
here=$(cd "$(dirname "$0")/.." && pwd) base=${AWS_ENDPOINT_URL_LAMBDA:?} rounds=${1:-6} settings="1 2 4 8"
work=$(mktemp -d)
export MAYFLY_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID MAYFLY_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY AWS_PAGER=""
sudo systemctl stop mayfly
daemon=
ends() { [ -z "$daemon" ] || { kill "$daemon"; wait "$daemon" || true; }; daemon=; }
trap 'ends; rm -rf "$work"' EXIT
begins() { # ARGS…
    ends
    mayfly serve --urls "$@" >> "$work/daemon.log" 2>&1 &
    daemon=$!
    for _ in $(seq 50); do curl -sf "$base/healthz" > /dev/null && return; sleep 0.2; done
    cat "$work/daemon.log" >&2; exit 1
}
begins
(cd "$here/examples/python" && zip -q "$work/python.zip" ./*)
aws lambda delete-function --function-name bench-starting > /dev/null 2>&1 || true
aws lambda create-function --function-name bench-starting --runtime python3.13 --handler app.handler --memory-size 256 \
    --timeout 60 --role arn:aws:iam::000000000000:role/none --zip-file "fileb://$work/python.zip" > /dev/null
for _ in $(seq 300); do
    [ "$(aws lambda get-function-configuration --function-name bench-starting | jq -r .State)" = Pending ] || break
    sleep 0.5
done
for _ in $(seq "$rounds"); do
    for s in $settings; do
        begins --starting "$s"
        for n in 1 2 3 4 5 6 7 8; do
            curl -s -o /dev/null -w '%{http_code} %{time_total}\n' "$base/_/bench-starting/" > "$work/one.$n" &
            asked[n]=$!
        done
        wait "${asked[@]}"
        cat "$work"/one.* | awk '{ print ($1 == 200), $2 * 1000 }' >> "$work/at.$s"
    done
done
printf '## starting: 8 requests at once\n  %-22s %9s %9s %9s %9s %9s\n' "ms, started at once" count failed p50 p95 max
for s in $settings; do
    sort -n -k2,2 "$work/at.$s" | awk -v s="$s" '{ v[NR] = $2; bad += !$1 } END {
        printf "  %-22s %9d %9d %9.0f %9.0f %9.0f\n", s, NR, bad, v[int((NR + 1) / 2)], v[int(NR * .95 + .999)], v[NR] }'
done
aws lambda delete-function --function-name bench-starting > /dev/null
