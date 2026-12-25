#!/bin/bash
# Walks through mayfly, for a screen recording. `prepare` deploys the functions first, which takes about a minute, and
# `show` is what to record, which takes about two. `clean` removes them.
# Needs what tests/acceptance.sh needs, mayfly and vx among it. usage: demo/demo.sh prepare|show|clean     PACE=1
set -uo pipefail
here=$(cd "$(dirname "$0")/.." && pwd) base=${AWS_ENDPOINT_URL_LAMBDA:?}
export AWS_PAGER=""
role=arn:aws:iam::000000000000:role/none snap="--snap-start ApplyOn=PublishedVersions"
work=$(mktemp -d); trap 'rm -rf "$work"' EXIT
cd "$work" || exit

says() { printf '\n\033[1;36m# %s\033[0m\n' "$*"; sleep "$(awk "BEGIN { print 2.5 * ${PACE:-1} }")"; }
runs() { printf '\033[1m$ %s\033[0m\n' "$1"; sleep "$(awk "BEGIN { print 1 * ${PACE:-1} }")"; eval "$1" < /dev/null; }
code() { cp "$here/examples/$1"/* "$work" && (cd "$here/examples/$1" && zip -q "$work/$1.zip" ./*); }
ready() {
    for name; do
        until [ "$(aws lambda get-function-configuration --function-name "$name" | jq -r .State)" != Pending ]; do sleep 0.5; done
    done
}
create() { aws lambda create-function --role $role --timeout 30 "$@" | jq -c '{FunctionName, State}'; }
timed="curl -s -o /dev/null -w '%{time_total} s in %header{x-mayfly-machine}\n' \$URL"
page() { clear; says "$1"; }
clean() {
    for name in hello shop table table-snap; do aws lambda delete-function --function-name "$name" > /dev/null 2>&1; done
}

prepare() {
    clean; code python; code shop; code heavy
    # A Python that is told to abort then writes where it was.
    create --function-name shop --runtime python3.13 --handler app.handler --zip-file fileb://shop.zip --memory-size 256 \
        --timeout 3 --environment 'Variables={PYTHONFAULTHANDLER=1}'
    create --function-name table --runtime python3.13 --handler app.handler --zip-file fileb://heavy.zip --memory-size 512
    # shellcheck disable=SC2086
    create --function-name table-snap --runtime python3.13 --handler app.handler --zip-file fileb://heavy.zip --memory-size 512 $snap
    ready shop table table-snap
}

kept() { # TEXT: the beginning of the id of the kept request that says so, once there is one
    until mayfly failures shop | grep -q "$1"; do sleep 0.2; done
    mayfly failures shop | grep -m1 "$1" | cut -c1-6
}

show() {
    code python; cp "$here/examples/shop/app.py" shop.py
    aws lambda delete-function --function-name hello > /dev/null 2>&1
    export ROLE=$role URL=$base/_
    page "mayfly: Lambda's API on virtax, with a machine of its own for every request."
    says "Recorded on one of GitHub's free runners, by the repository's own workflow. Nothing is sped up."
    says "The function is an ordinary Lambda function, and this is the AWS CLI, pointed at mayfly."
    runs "sed -n '/^served/,/left_behind\"/p' app.py"
    sleep 2
    runs "aws lambda create-function --function-name hello --runtime python3.13 --handler app.handler \\
      --role $ROLE --zip-file fileb://python.zip --memory-size 256 \\
      --tags mayfly:standby=1 | jq -c '{Runtime, State}'"
    says "mayfly boots AWS's own Python image, puts the code in it, and takes a virtax point."
    ready hello; sleep 2
    page "'served' is a global counter, and each request leaves a file behind. No request finds either."
    for n in 1 2 3; do
        echo "{\"name\": \"request $n\"}" > event.json
        runs "aws lambda invoke --function-name hello --payload fileb://event.json out.json > said.json
  jq -c '{hello, served, found_left_behind, uuid4}' out.json"
        sleep 1
    done
    says "Each ran in a virtual machine of its own. This one was waiting, and this one is made for the request:"
    runs "$timed/hello/"
    runs "$timed/table-snap/"
    says "The second loads a table of 600,000 rows as it starts. SnapStart spares it that. Without:"
    runs "$timed/table/"
    sleep 1
    page "So a point is a request's whole past. This request fails: its coupon is valid in a few seconds."
    echo "{\"price\": 20, \"coupon\": 5, \"valid_from\": $(($(date +%s) + 8))}" > early.json
    runs "aws lambda invoke --function-name shop --payload fileb://early.json out.json | jq -c .FunctionError"
    says "mayfly had recorded nothing. It answered, then took a point of the machine. Now the coupon is valid."
    runs "mayfly failures shop | cut -c 1-105"
    ID=$(kept valid); export ID
    runs "mayfly replay $ID --times 3 | cut -c 1-105"
    sleep 5
    page "This request hangs, and is stopped after three seconds."
    runs "sed -n '/^lock/,/return order/p' shop.py"
    echo '{"price": 20, "slowly": true}' > hangs.json
    runs "aws lambda invoke --function-name shop --payload fileb://hangs.json out.json | jq -c .FunctionError"
    ID=$(kept Timedout); export ID
    sleep 2
    page "Its machine, as the request left it. The process still hangs there, so it can be asked where:"
    runs "mayfly open $ID | tee opened"
    M=$(grep -om1 'mch_[a-z0-9]*' opened) P=$(sed -n 's/.*It is process \([0-9]*\).*/\1/p' opened); export M
    runs "vx machine exec \$M -- sh -c 'cat /proc/$P/wchan; echo; kill -ABRT $P'; sleep 1"
    runs "vx machine logs \$M 2>&1 | grep -A3 'most recent call first'"
    sleep 2
    says "It took the lock, and waits for itself to let go."
    mayfly close > /dev/null
    says "One request, one machine. The code, the tests and the numbers are in the repository."
}

case ${1:-} in
    prepare | show | clean) "$1" ;;
    *) echo "usage: demo/demo.sh prepare|show|clean" >&2; exit 2 ;;
esac
