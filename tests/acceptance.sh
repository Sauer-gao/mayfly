#!/bin/bash
# Checks a running mayfly with the AWS CLI, unchanged, as its client. It makes functions named mayfly-test-* and
# removes them. Needs aws, jq, zip and curl, and in the environment what the AWS CLI reads:
#   AWS_ENDPOINT_URL_LAMBDA AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_DEFAULT_REGION
set -uo pipefail
here=$(cd "$(dirname "$0")/.." && pwd)
base=${AWS_ENDPOINT_URL_LAMBDA:?}
work=$(mktemp -d)
passed=0 failed=0
export AWS_PAGER="" AWS_MAX_ATTEMPTS=1

is() { # WHAT GOT WANTED
    if [ "$2" = "$3" ]; then passed=$((passed + 1)); echo "ok    $1"
    else failed=$((failed + 1)); echo "WRONG $1"; echo "      got    $2"; echo "      wanted $3"; fi
}
lambda() { aws lambda "$@"; }
zipped() { # DIR -> file
    rm -f "$work/code.zip"; (cd "$1" && zip -qr "$work/code.zip" .); echo "fileb://$work/code.zip"
}
settled() { # NAME: waits until it is made, or not
    for _ in $(seq 300); do
        state=$(lambda get-function-configuration --function-name "$1" | jq -r '.State + "/" + (.LastUpdateStatus // "")')
        case $state in Pending* | */InProgress) sleep 0.5 ;; *) break ;; esac
    done
    echo "$state"
}
make() { # NAME RUNTIME HANDLER DIR MORE…
    local name=$1 runtime=$2 handler=$3 dir=$4; shift 4
    lambda create-function --function-name "$name" --runtime "$runtime" --handler "$handler" \
        --role arn:aws:iam::000000000000:role/none --zip-file "$(zipped "$dir")" "$@" > /dev/null || return
    settled "$name"
}
call() { # NAME PAYLOAD MORE… -> the answer's JSON in $work/out, the CLI's own in $work/said
    local name=$1 payload=$2; shift 2
    lambda invoke --function-name "$name" --cli-binary-format raw-in-base64-out --payload "$payload" "$@" \
        "$work/out" > "$work/said" 2> "$work/err"
}
out() { jq -r "$1" "$work/out"; }
said() { jq -r "$1" "$work/said"; }
# shellcheck disable=SC2317
gone() {
    for name in $(lambda list-functions | jq -r '.Functions[].FunctionName | select(startswith("mayfly-test-"))'); do
        lambda delete-function --function-name "$name"
    done
    rm -rf "$work"
}
trap gone EXIT

isolation() { # NAME: three requests in a row, each of which finds nothing of the one before
    for n in 1 2 3; do
        call "$1" "{\"name\":\"$n\"}" --log-type Tail
        is "$1: request $n is the first of its machine" "$(out '[.hello, .served, .found_left_behind] | @csv')" "\"$n\",1,false"
        out .uuid4 >> "$work/$1.ids"
    done
    is "$1: every uuid is its own" "$(sort -u "$work/$1.ids" | wc -l)" 3
    is "$1: the log is the request's" "$(said .LogResult | base64 -d | grep -c 'event:.*"name": *"3"')" 1
    is "$1: the log ends with Lambda's report" "$(said .LogResult | base64 -d | tail -1 | cut -c1-18)" "REPORT RequestId: "
}

echo "# python, with the AWS CLI alone"
is "python is made" "$(make mayfly-test-py python3.13 app.handler "$here/examples/python" --memory-size 512 --timeout 5)" Active/Successful
isolation mayfly-test-py
left=$(out .remaining_ms)
is "python: the deadline is the function's timeout" "$((left > 3000 && left <= 5000))" 1
is "a second create is refused" "$(make mayfly-test-py python3.13 app.handler "$here/examples/python" 2>&1 | grep -c ResourceConflictException)" 1

echo "# errors"
mkdir "$work/bad"
cat > "$work/bad/app.py" << 'PY'
import os, sys, time
def handler(event, context):
    print("asked to", event["do"], flush=True)
    if event["do"] == "raise": raise ValueError("as asked")
    if event["do"] == "exit": os._exit(7)
    if event["do"] == "sleep": time.sleep(60)
    if event["do"] == "big": return "x" * event["bytes"]
    if event["do"] == "eat": x = bytearray(2 << 30); return len(x)
    return event
PY
is "the errors' function is made" "$(make mayfly-test-bad python3.13 app.handler "$work/bad" --memory-size 512 --timeout 2)" Active/Successful
call mayfly-test-bad '{"do":"raise"}'
is "an exception is the caller's to see" "$(said .FunctionError) $(out '.errorType + ": " + .errorMessage')" "Unhandled ValueError: as asked"
call mayfly-test-bad '{"do":"exit"}'
is "an exit is an error" "$(out .errorType)" Runtime.ExitError
call mayfly-test-bad '{"do":"sleep"}' --log-type Tail
is "a timeout is an error" "$(out '.errorType + (.errorMessage | sub("RequestId: [^ ]*"; ""))')" "Sandbox.Timedout Error: Task timed out after 2.00 seconds"
is "a timeout keeps the log" "$(said .LogResult | base64 -d | grep -c 'asked to sleep')" 1
call mayfly-test-bad '{"do":"big","bytes":6000000}'
is "an answer of 6 MB arrives" "$(wc -c < "$work/out")" 6000002
call mayfly-test-bad '{"do":"big","bytes":6300000}'
is "a larger one is an error" "$(out .errorType)" Function.ResponseSizeTooLarge
call mayfly-test-bad '{"do":"eat"}'
is "a function out of memory is an error" "$(said .FunctionError)" Unhandled
call mayfly-test-bad '{"do":"nothing"}'
is "none of that harmed the next request" "$(out .do)" nothing
call mayfly-test-none '{}'
is "an unknown function is not found" "$(grep -c ResourceNotFoundException "$work/err")" 1
code=$(curl -s --noproxy '*' -o /dev/null -w '%{http_code}' -X POST -d '{}' "$base/2015-03-31/functions/mayfly-test-bad/invocations")
is "an unsigned request is refused" "$code" 403
AWS_SECRET_ACCESS_KEY=wrong call mayfly-test-bad '{}'
is "a wrongly signed one too" "$(grep -c InvalidSignatureException "$work/err")" 1

echo "# code that does not start"
mkdir "$work/broken"; echo 'import no_such_module' > "$work/broken/app.py"
is "it is Failed" "$(make mayfly-test-broken python3.13 app.handler "$work/broken" --memory-size 512)" Failed/
reason=$(lambda get-function-configuration --function-name mayfly-test-broken | jq -r .StateReason)
is "it says why" "$(grep -c "No module named 'no_such_module'" <<< "$reason")" 1

echo "# a new version"
lambda update-function-code --function-name mayfly-test-bad --zip-file "$(zipped "$here/examples/python")" > /dev/null
is "the update is made" "$(settled mayfly-test-bad)" Active/Successful
call mayfly-test-bad '{"name":"new"}'
is "the new code answers" "$(out .hello) $(said .ExecutedVersion)" "new 2"

echo "# eight at once"
for n in $(seq 8); do
    curl -s --noproxy '*' "$base/_/mayfly-test-py/some/path?n=$n" > "$work/at-once.$n" &
done
wait $(jobs -p)
is "each has a machine of its own" "$(cat "$work"/at-once.* | jq -c .served | sort | uniq -c | tr -s ' ')" " 8 1"
is "each has its own request" "$(cat "$work"/at-once.* | jq -r .request_id | sort -u | wc -l)" 8

echo "# removed"
lambda delete-function --function-name mayfly-test-bad
call mayfly-test-bad '{}'
is "a removed function is not found" "$(grep -c ResourceNotFoundException "$work/err")" 1

echo "$passed passed, $failed failed"
[ "$failed" = 0 ]
