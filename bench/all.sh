#!/bin/bash
# Makes the functions it needs, measures them, prints every number the README has, and removes them. Its parts run one
# after another, for two at once would slow each other. All of them take about thirteen minutes on a laptop.
#   cold     what a request would wait for with no point to start from: a disk of the image, the boot, the code, the
#            start of the function. Each round is a deployment
#   turns    small functions, one request at a time
#   heavy    a function that is slow to start, with SnapStart and without, one request at a time
#   standby  functions with a fork waiting, one request at a time
#   burst    1, 2, 4 and 8 requests at once, to a function with no fork waiting
#   load     requests at a steady rate, whether or not the ones before are answered: with no fork waiting, and with as
#            many as mayfly finds worth it
#   rehearsal  what it saves to start a function once before its point is taken, one request at a time and eight at once.
#            Only when asked for
#   faults   what KVM had to do for one request, counted. Only on the worker itself, with sudo, and only when asked for
# Needs what tests/acceptance.sh needs, and a daemon with --urls.
# usage: bench/all.sh [PART…]     ROUNDS=20 COLD=8 BURSTS=5 RATES="1 2 4 5 6 8" SECONDS_EACH=15
set -euo pipefail
here=$(cd "$(dirname "$0")/.." && pwd) base=${AWS_ENDPOINT_URL_LAMBDA:?}
rounds=${ROUNDS:-20} cold=${COLD:-8} bursts=${BURSTS:-5} rates=${RATES:-1 2 4 5 6 8} each=${SECONDS_EACH:-15}
export AWS_PAGER="" MAYFLY=$base
snap="--snap-start ApplyOn=PublishedVersions"
work=$(mktemp -d)
drop() { local name; for name; do aws lambda delete-function --function-name "bench-$name" > /dev/null 2>&1 || true; done; }
trap 'drop python python-snap node rust table table-snap python-ready node-ready python-many python-not node-not; rm -rf "$work"' EXIT

make() { # NAME RUNTIME HANDLER EXAMPLE MEMORY MORE…: a function bench-NAME, waited for
    local name=bench-$1 runtime=$2 handler=$3 example=$4 memory=$5 state; shift 5
    drop "${name#bench-}"
    if [ "$example" = bare ]; then
        # Built beforehand, in examples/bare: cargo build --release --target x86_64-unknown-linux-musl
        cp "${BOOTSTRAP:-$here/examples/bare/target/x86_64-unknown-linux-musl/release/bootstrap}" "$work/bootstrap"
        (cd "$work" && zip -q bare.zip bootstrap)
    else
        (cd "$here/examples/$example" && zip -q "$work/$example.zip" ./*)
    fi
    aws lambda create-function --function-name "$name" --runtime "$runtime" --handler "$handler" --timeout 60 \
        --role arn:aws:iam::000000000000:role/none --zip-file "fileb://$work/$example.zip" --memory-size "$memory" "$@" > /dev/null
    for _ in $(seq 300); do
        state=$(aws lambda get-function-configuration --function-name "$name" | jq -r .State)
        [ "$state" = Pending ] || break
        sleep 0.5
    done
    [ "$state" = Active ] || { echo "$name is $state" >&2; exit 1; }
}
python="python3.13 app.handler python 256" node="nodejs22.x index.handler node 256" table="python3.13 app.handler heavy 512"

row() { # LABEL FILE COLUMN: median, p95 and most of a column of numbers
    sort -n -k"$3,$3" "$2" | awk -v l="$1" -v c="$3" '{ v[NR] = $c } END { printf "  %-22s %9d %9.0f %9.0f %9.0f\n", l, NR, v[int((NR + 1) / 2)], v[int(NR * .95 + .999)], v[NR] }'
}
title() { printf '\n## %s\n  %-22s %9s %9s %9s %9s\n' "$1" ms count p50 p95 max; }

cold() {
    local n kind
    for n in $(seq "$cold"); do
        for kind in python node; do
            # shellcheck disable=SC2086
            make "$kind" ${!kind} $snap --tags mayfly:repeats-randomness=accepted
            # The AWS CLI leaves out what AWS has not told it of.
            curl -s --noproxy '*' --aws-sigv4 "aws:amz:$AWS_DEFAULT_REGION:lambda" --user "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY" \
                "$base/2015-03-31/functions/bench-$kind" |
                jq -r '.Mayfly.Steps | "\(.image_ms + .boot_ms + .code_ms + .init_ms) \(.image_ms) \(.boot_ms) \(.init_ms)"' >> "$work/cold.$kind"
        done
    done
    title "cold: no point to start from"
    for kind in python node; do
        row "$kind, whole" "$work/cold.$kind" 1
        row "  disk of the image" "$work/cold.$kind" 2
        row "  boot" "$work/cold.$kind" 3
        row "  start of the function" "$work/cold.$kind" 4
    done
}
# shellcheck disable=SC2086
turns() {
    make rust provided.al2023 bootstrap bare 256 $snap; make python $python; make python-snap $python $snap; make node $node
    printf '\n## turns: no fork waiting\n'
    "$here/bench/run.sh" "$rounds" 0 bench-rust bench-python bench-python-snap bench-node
}
# shellcheck disable=SC2086
heavy() {
    make table $table; make table-snap $table $snap
    printf '\n## heavy: a function that loads a table first\n'
    "$here/bench/run.sh" "$rounds" 0 bench-table bench-table-snap
}
# shellcheck disable=SC2086
standby() {
    make python-ready $python --tags mayfly:standby=1; make node-ready $node --tags mayfly:standby=1
    sleep 6
    printf '\n## standby: a fork waiting\n'
    "$here/bench/run.sh" "$rounds" 2 bench-python-ready bench-node-ready
}
at_once() { # NAME MANY FILE: adds whether each was answered, and its time
    local n
    for n in $(seq "$2"); do
        curl -s --noproxy '*' -o /dev/null -w '%{http_code} %{time_total}\n' "$base/_/$1/" > "$work/one.$n" &
    done
    wait
    cat "$work"/one.* | awk '{ print ($1 == 200), $2 * 1000 }' >> "$3"
    rm "$work"/one.*
    sleep 1
}
# shellcheck disable=SC2086
burst() {
    make python $python
    for _ in $(seq "$bursts"); do
        for many in 1 2 4 8; do at_once bench-python "$many" "$work/burst.$many"; done
    done
    title "burst: requests at once, no fork waiting"
    for many in 1 2 4 8; do row "$many at once" "$work/burst.$many" 2; done
    echo "  failed: $(cat "$work"/burst.* | awk '$1 != 1' | wc -l)"
}

at_rate() { # NAME RATE FILE: sends the requests when they are due, and waits for all
    local began=${EPOCHREALTIME/./} left n
    for n in $(seq $(($2 * each))); do
        left=$((began + n * 1000000 / $2 - ${EPOCHREALTIME/./}))
        [ $left -le 0 ] || sleep "$(printf '%d.%06d' $((left / 1000000)) $((left % 1000000)))"
        curl -s --noproxy '*' -o /dev/null -w '%{http_code} %{time_total}\n' "$base/_/$1/" > "$work/one.$n" &
    done
    wait
    cat "$work"/one.* | awk '{ print $1, $2 * 1000 }' > "$3"
    rm "$work"/one.*
}
# shellcheck disable=SC2086
load() {
    local kind rate
    make python $python; make python-many $python --tags mayfly:standby=1-8
    title "load: requests at a steady rate, $each s of each"
    for kind in python python-many; do
        for rate in $rates; do
            at_rate "bench-$kind" "$rate" "$work/load"
            grep '^200 ' "$work/load" > "$work/load.good" || true
            row "${kind/python-many/standby 1-8} $rate/s" "$work/load.good" 2
            grep -v '^200 ' "$work/load" | cut -d' ' -f1 | sort | uniq -c | awk '{ print "    answered " $2 ": " $1 }' || true
            sleep 5
        done
    done
}

# shellcheck disable=SC2086
rehearsal() {
    local kind
    for kind in python node; do make "$kind" ${!kind}; make "$kind-not" ${!kind} --tags mayfly:rehearse=no; done
    printf '\n## rehearsal: functions whose start was rehearsed before the point, and the same ones not\n'
    "$here/bench/run.sh" "$rounds" 1 bench-python bench-python-not bench-node bench-node-not
    for _ in $(seq "$bursts"); do
        for kind in python python-not node node-not; do at_once "bench-$kind" 8 "$work/rehearsal.$kind"; done
    done
    title "rehearsal: eight requests at once"
    for kind in python python-not node node-not; do row "$kind" "$work/rehearsal.$kind" 2; done
    echo "  failed: $(cat "$work"/rehearsal.* | awk '$1 != 1' | wc -l)"
}

# shellcheck disable=SC2086
faults() {
    make rust provided.al2023 bootstrap bare 256 $snap; make python $python; make python-snap $python $snap; make node $node
    make table $table; make table-snap $table $snap
    printf '\n## faults: what KVM did for one request, the mean of 5\n'
    sudo env MAYFLY="$base" "$here/bench/faults.sh" 5 bench-rust bench-python bench-python-snap bench-node bench-table bench-table-snap
}

[ $# -gt 0 ] || set -- cold turns heavy standby burst load
for part; do "$part"; done
