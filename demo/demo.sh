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
    for name in hello node table table-snap; do aws lambda delete-function --function-name "$name" > /dev/null 2>&1; done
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
    code node; code python
    aws lambda delete-function --function-name hello > /dev/null 2>&1
    export ROLE=$role URL=$base/_
    page "mayfly: a Lambda-compatible endpoint on virtax. Every request gets a machine of its own."
    says "Recorded on a laptop, three levels of virtualization deep: the times are not virtax's best."
    says "The function is an ordinary Lambda function, and this is the AWS CLI, pointed at mayfly."
    runs "sed -n '/^served/,/left_behind\"/p' app.py"
    sleep 2
    runs "aws lambda create-function --function-name hello --runtime python3.13 --handler app.handler \\
      --role $ROLE --zip-file fileb://python.zip --memory-size 256 \\
      --tags mayfly:standby=1 | jq -c '{Runtime, State}'"
    says "mayfly boots AWS's own Python image, puts the code in it, and takes a virtax point."
    ready hello; sleep 4
    page "'served' is a global counter, and each request leaves a file behind. No request finds either."
    for n in 1 2 3; do
        echo "{\"name\": \"request $n\"}" > event.json
        runs "aws lambda invoke --function-name hello --payload fileb://event.json out.json > said.json
  jq -c '{hello, served, found_left_behind, uuid4}' out.json"
        sleep 3
    done
    says "Each request ran in a virtual machine of its own. With one waiting ahead, this is what it takes:"
    for _ in 1 2 3; do runs "$timed/hello/"; sleep 3; done
    sleep 1
    page "Some functions are slow to start. This one loads a table of 600,000 rows first."
    runs "$timed/table/"
    says "The same with SnapStart: virtax captured it with the table loaded, and it carries on from there."
    runs "$timed/table-snap/"
    sleep 1
    page "But a copy of a started program has a copy of its random numbers. For Node, that is all of them, so:"
    runs "aws lambda create-function --function-name node-snap --runtime nodejs22.x --handler index.handler \\
      --role $ROLE --zip-file fileb://node.zip \\
      --snap-start ApplyOn=PublishedVersions 2>&1 | fold -s -w 100"
    sleep 3
    says "Without SnapStart, Node starts in its own fork, and every id is its own."
    for _ in 1 2 3; do runs "curl -s \$URL/node/ | jq -c '{served, uuid4}'"; sleep 3; done
    says "One request, one machine. The code, the tests and the numbers are in the repository."
}

case ${1:-} in
    prepare | show | clean) "$1" ;;
    *) echo "usage: demo/demo.sh prepare|show|clean" >&2; exit 2 ;;
esac
