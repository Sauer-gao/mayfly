#!/bin/bash
# Walks through mayfly, for a screen recording. `prepare` deploys the functions first, which takes about a minute, and
# `show` is what to record, which takes about two. `clean` removes them.
# Needs what tests/acceptance.sh needs. usage: demo/demo.sh prepare|show|clean     PACE=1
set -uo pipefail
here=$(cd "$(dirname "$0")/.." && pwd) base=${AWS_ENDPOINT_URL_LAMBDA:?}
export AWS_PAGER=""
role=arn:aws:iam::000000000000:role/none snap="--snap-start ApplyOn=PublishedVersions"
work=$(mktemp -d); trap 'rm -rf "$work"' EXIT
cd "$work" || exit

says() { printf '\n\033[1;36m# %s\033[0m\n' "$*"; sleep "$(awk "BEGIN { print 2.5 * ${PACE:-1} }")"; }
runs() { printf '\033[1m$ %s\033[0m\n' "$1"; sleep "$(awk "BEGIN { print 1 * ${PACE:-1} }")"; eval "$1"; }
code() { (cd "$here/examples/$1" && zip -q "$work/$1.zip" ./*.py ./*.mjs 2> /dev/null); }
ready() {
    for name; do
        until [ "$(aws lambda get-function-configuration --function-name "$name" | jq -r .State)" != Pending ]; do sleep 0.5; done
    done
}
create() { aws lambda create-function --role $role --timeout 30 "$@" | jq -c '{FunctionName, State}'; }
timed() { curl -s --noproxy '*' -o /dev/null -w '%{time_total} s\n' "$base/_/$1/"; }
clean() {
    for name in hello node table table-snap; do aws lambda delete-function --function-name "$name" 2> /dev/null; done
}

prepare() {
    clean; code python; code node; code heavy
    create --function-name node --runtime nodejs22.x --handler index.handler --zip-file fileb://node.zip --memory-size 256 --tags mayfly:standby=1
    create --function-name table --runtime python3.13 --handler app.handler --zip-file fileb://heavy.zip --memory-size 512
    # shellcheck disable=SC2086
    create --function-name table-snap --runtime python3.13 --handler app.handler --zip-file fileb://heavy.zip --memory-size 512 $snap
    ready node table table-snap
}

show() {
    code python; code node
    aws lambda delete-function --function-name hello 2> /dev/null
    clear
    says "mayfly: a Lambda endpoint on virtax. Every request gets a machine of its own."
    says "This is the AWS CLI, pointed at mayfly. The function is an ordinary Lambda function."
    runs "grep -A8 'def handler' $here/examples/python/app.py"
    runs "aws lambda create-function --function-name hello --runtime python3.13 --handler app.handler --role $role --zip-file fileb://python.zip --memory-size 256 --tags mayfly:standby=1 | jq -c '{Runtime, State}'"
    says "mayfly boots AWS's own Python image, puts the code in it, and takes a virtax point."
    ready hello; sleep 4
    says "'served' is a global counter, and each request leaves a file behind. No request finds either."
    for n in 1 2 3; do
        runs "aws lambda invoke --function-name hello --cli-binary-format raw-in-base64-out --payload '{\"name\":\"$n\"}' out.json > said.json; jq -c '{hello, served, found_left_behind, uuid4}' out.json"
        sleep 3
    done
    says "Each of those was a new virtual machine. With one waiting ahead, this is what a request takes:"
    for _ in 1 2 3; do runs "curl -s -o /dev/null -w '%{time_total} s\n' $base/_/hello/"; sleep 3; done
    says "Some functions are slow to start. This one loads a table of 600,000 rows first."
    runs "timed table"
    says "The same with SnapStart: virtax captured it after it loaded the table, and a request carries on from there."
    runs "timed table-snap"
    says "But a copy of a started program has a copy of its random numbers. For Node that is all of them, so:"
    runs "aws lambda create-function --function-name node-snap --runtime nodejs22.x --handler index.handler --role $role --zip-file fileb://node.zip $snap 2>&1 | fold -s -w 100"
    says "Without SnapStart, Node starts in its own fork, and every id is its own."
    for _ in 1 2 3; do runs "curl -s $base/_/node/ | jq -c '{served, uuid4}'"; sleep 3; done
    says "One request, one machine. The code, the tests and the numbers are in the repository."
}

case ${1:-} in
    prepare | show | clean) "$1" ;;
    *) echo "usage: demo/demo.sh prepare|show|clean" >&2; exit 2 ;;
esac
