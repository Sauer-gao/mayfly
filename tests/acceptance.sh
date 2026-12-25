#!/bin/bash
# Checks a running mayfly with the AWS CLI, unchanged, as its client. It makes functions named mayfly-test-* and
# removes them. Needs aws, jq, zip and curl, and in the environment what the AWS CLI reads:
#   AWS_ENDPOINT_URL_LAMBDA AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_DEFAULT_REGION
# The part replay also runs mayfly and vx, which read VIRTAX_API and VIRTAX_API_KEY. MAYFLY and VX say how to run them,
# when that is not by their names.
# The parts share nothing and run at once, each with its functions. One that has not ended after LIMIT seconds is stopped,
# and what it was waiting for is shown. usage: tests/acceptance.sh [PART…]     LIMIT=600
set -uo pipefail
here=$(cd "$(dirname "$0")/.." && pwd)
base=${AWS_ENDPOINT_URL_LAMBDA:?}
all=$(mktemp -d)
export AWS_PAGER="" AWS_MAX_ATTEMPTS=1

is() { # WHAT GOT WANTED
    if [ "$2" = "$3" ]; then echo "ok    $1"
    else echo "WRONG $1"; echo "      got    $2"; echo "      wanted $3"; fi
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
    rm -f "$work/out" "$work/said"
    lambda invoke --function-name "$name" --cli-binary-format raw-in-base64-out --payload "$payload" "$@" \
        "$work/out" > "$work/said" 2> "$work/err"
}
out() { if [ -f "$work/out" ]; then jq -r "$1" "$work/out"; else tail -1 "$work/err"; fi; }
said() { if [ -s "$work/said" ]; then jq -r "$1" "$work/said"; else tail -1 "$work/err"; fi; }
# shellcheck disable=SC2317
gone() {
    for name in $(lambda list-functions | jq -r '.Functions[].FunctionName | select(startswith("mayfly-test-"))'); do
        lambda delete-function --function-name "$name" > /dev/null
    done
    rm -rf "$all"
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

python() {
    is "python is made, with SnapStart" "$(make mayfly-test-py python3.13 app.handler "$here/examples/python" --memory-size 256 --timeout 5 --snap-start ApplyOn=PublishedVersions)" Active/Successful
    isolation mayfly-test-py
    left=$(out .remaining_ms)
    is "the deadline is the function's timeout" "$((left > 3000 && left <= 5000))" 1
    is "a second create is refused" "$(make mayfly-test-py python3.13 app.handler "$here/examples/python" 2>&1 | grep -c ResourceConflictException)" 1
    # Six at once.
    for n in $(seq 6); do
        curl -s --noproxy '*' -o "$work/at-once.$n" -w '%header{x-mayfly-machine}\n' "$base/_/mayfly-test-py/some/path?n=$n" > "$work/machine.$n" &
    done
    # shellcheck disable=SC2046
    wait $(jobs -p)
    is "each has a machine of its own" "$(cat "$work"/at-once.* | jq -c .served | sort | uniq -c | tr -s ' ')" " 6 1"
    is "and virtax has six names for them" "$(cat "$work"/machine.* | grep '^mch_' | sort -u | wc -l)" 6
    is "each has its own request" "$(cat "$work"/at-once.* | jq -r .request_id | sort -u | wc -l)" 6
}

node() {
    is "node is made" "$(make mayfly-test-node nodejs22.x index.handler "$here/examples/node" --memory-size 256 --timeout 5)" Active/Successful
    isolation mayfly-test-node
    said=$(make mayfly-test-repeats nodejs22.x index.handler "$here/examples/node" --snap-start ApplyOn=PublishedVersions 2>&1)
    is "node has no SnapStart by accident" "$(grep -c 'InvalidParameterValueException.*crypto.randomUUID' <<< "$said")" 1
}

plain() {
    is "python is made, without SnapStart" "$(make mayfly-test-plain python3.13 app.handler "$here/examples/python" --memory-size 256 --timeout 5)" Active/Successful
    isolation mayfly-test-plain
}

standby() {
    is "one with two forks waiting is made" "$(make mayfly-test-standby python3.13 app.handler "$here/examples/python" --memory-size 256 --timeout 5 --snap-start ApplyOn=PublishedVersions --tags mayfly:standby=2)" Active/Successful
    sleep 8
    isolation mayfly-test-standby
    sleep 8
    waited=$(curl -s --noproxy '*' -o /dev/null -w '%header{x-mayfly-start-us}' "$base/_/mayfly-test-standby/")
    is "a request finds its machine waiting" "$waited" 0
}

hooks() {
    mkdir "$work/hooks"
    cat > "$work/hooks/app.py" << 'PY'
import random
from snapshot_restore_py import register_after_restore
restored = 0
@register_after_restore
def reseed():
    global restored
    restored += 1
    random.seed()
def handler(event, context):
    return {"restored": restored, "random": random.random()}
PY
    is "python with a restore hook is made" "$(make mayfly-test-hooks python3.13 app.handler "$work/hooks" --memory-size 256 --timeout 8 --snap-start ApplyOn=PublishedVersions)" Active/Successful
    for _ in 1 2 3; do call mayfly-test-hooks '{}'; out .restored >> "$work/restored"; out .random >> "$work/random"; done
    is "the hook runs once in every fork" "$(sort "$work/restored" | uniq -c | tr -s ' ')" " 3 1"
    is "and reseeds random" "$(sort -u "$work/random" | wc -l)" 3
}

steady() {
    # From the moment it is asked for, a function is never unknown: not while it is made, nor right after.
    seen() { # NAME SECONDS: the HTTP statuses of looking at it all that time
        local ends=$((SECONDS + $2))
        while [ $SECONDS -lt $ends ]; do
            curl -s --noproxy '*' -o /dev/null -w '%{http_code}\n' --aws-sigv4 "aws:amz:$AWS_DEFAULT_REGION:lambda" \
                --user "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY" "$base/2015-03-31/functions/$1"
        done | sort -u | tr '\n' ' '
    }
    for n in 1 2 3; do
        lambda create-function --function-name "mayfly-test-steady-$n" --runtime python3.13 --handler app.handler \
            --role arn:aws:iam::000000000000:role/none --zip-file "$(zipped "$here/examples/python")" > /dev/null
        seen "mayfly-test-steady-$n" 30 > "$work/seen.$n" &
        sleep 0.4
    done
    lambda delete-function --function-name mayfly-test-steady-1 > /dev/null 2> "$work/err"
    is "one that is being made is not removed" "$(grep -c ResourceConflictException "$work/err")" 1
    # shellcheck disable=SC2046
    wait $(jobs -p)
    is "a function is there from its creation on" "$(xargs -n1 < <(cat "$work"/seen.*) | sort -u | xargs)" 200
    is "and ends up made" "$(settled mayfly-test-steady-3)" Active/Successful
}

errors() {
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
    is "the errors' function is made" "$(make mayfly-test-bad python3.13 app.handler "$work/bad" --memory-size 512 --timeout 8)" Active/Successful
    call mayfly-test-bad '{"do":"raise"}'
    is "an exception is the caller's to see" "$(said .FunctionError) $(out '.errorType + ": " + .errorMessage')" "Unhandled ValueError: as asked"
    call mayfly-test-bad '{"do":"exit"}'
    is "an exit is an error" "$(out .errorType)" Runtime.ExitError
    call mayfly-test-bad '{"do":"sleep"}' --log-type Tail
    is "a timeout is an error" "$(out '.errorType + (.errorMessage | sub("RequestId: [^ ]*"; ""))')" "Sandbox.Timedout Error: Task timed out after 8.00 seconds"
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
}

versions() {
    mkdir "$work/broken"; echo 'import no_such_module' > "$work/broken/app.py"
    is "code that does not start is Failed with SnapStart" "$(make mayfly-test-new python3.13 app.handler "$work/broken" --memory-size 256 --timeout 8 --snap-start ApplyOn=PublishedVersions)" Failed/
    reason=$(lambda get-function-configuration --function-name mayfly-test-new | jq -r .StateReason)
    is "it says why" "$(grep -c "No module named 'no_such_module'" <<< "$reason")" 1
    is "without SnapStart it is made" "$(make mayfly-test-broken python3.13 app.handler "$work/broken" --memory-size 256 --timeout 8)" Active/Successful
    call mayfly-test-broken '{}'
    is "and its caller is told why" "$(said .FunctionError) $(out .errorType)" "Unhandled Runtime.ImportModuleError"
    lambda update-function-code --function-name mayfly-test-new --zip-file "$(zipped "$here/examples/python")" > /dev/null
    is "the update is made" "$(settled mayfly-test-new)" Active/Successful
    call mayfly-test-new '{"name":"new"}'
    is "the new code answers" "$(out .hello)" new
    # Two callers that do not stop for the update.
    touch "$work/updating"
    for n in 1 2; do
        while [ -e "$work/updating" ]; do
            curl -s --noproxy '*' -o /dev/null -w '%{http_code}\n' "$base/_/mayfly-test-new/"
        done > "$work/during.$n" &
    done
    lambda update-function-code --function-name mayfly-test-new --zip-file "$(zipped "$here/examples/python")" > /dev/null
    is "one more is made" "$(settled mayfly-test-new)" Active/Successful
    sleep 3
    rm "$work/updating"
    # shellcheck disable=SC2046
    wait $(jobs -p)
    is "no request fails while it is" "$(sort "$work"/during.* | uniq -c | awk '{ print $2, ($1 > 2) }')" "200 1"
    call mayfly-test-new '{"name":"newer"}'
    is "and it is the next version" "$(out .hello) $(said .ExecutedVersion)" "newer 2"
    lambda delete-function --function-name mayfly-test-new > /dev/null
    call mayfly-test-new '{}'
    is "a removed function is not found" "$(grep -c ResourceNotFoundException "$work/err")" 1
}

changes() {
    mkdir "$work/app"
    cat > "$work/app/app.py" << 'PY'
import os
def handler(event, context):
    return {"stage": os.environ.get("STAGE"), "memory": context.memory_limit_in_mb, "version": context.function_version}
PY
    is "one with a variable is made" "$(make mayfly-test-change python3.13 app.handler "$work/app" --memory-size 256 --timeout 8 --environment 'Variables={STAGE=one}' --tags team=a)" Active/Successful
    code=$(lambda get-function-configuration --function-name mayfly-test-change | jq -r .CodeSha256)
    is "the code's hash is that of the zip file" "$code" "$(openssl dgst -sha256 -binary "$work/code.zip" | base64)"
    lambda update-function-configuration --function-name mayfly-test-change --memory-size 512 --environment 'Variables={STAGE=two}' > /dev/null
    is "it is changed without its code" "$(settled mayfly-test-change)" Active/Successful
    call mayfly-test-change '{}'
    is "the code is the same, and the rest is new" "$(out '"\(.stage) \(.memory) \(.version)"')" "two 512 2"
    is "and so is the hash" "$(lambda get-function-configuration --function-name mayfly-test-change | jq -r .CodeSha256)" "$code"
    arn=$(lambda get-function-configuration --function-name mayfly-test-change | jq -r .FunctionArn)
    lambda tag-resource --resource "$arn" --tags mayfly:standby=1,to-go=x
    settled mayfly-test-change > /dev/null
    lambda untag-resource --resource "$arn" --tag-keys to-go
    settled mayfly-test-change > /dev/null
    is "tags come and go" "$(lambda list-tags --resource "$arn" | jq -cS .Tags)" '{"mayfly:standby":"1","team":"a"}'
    call mayfly-test-change '{}'
    is "and it still has its code" "$(out .stage)" two
    lambda update-function-configuration --function-name mayfly-test-change --runtime nodejs22.x > /dev/null 2> "$work/err"
    is "another runtime needs the code again" "$(grep -c InvalidParameterValueException "$work/err")" 1
    lambda delete-function --function-name mayfly-test-change > /dev/null
}

replay() {
    # shellcheck disable=SC2086
    mayfly() { ${MAYFLY:-command mayfly} "$@"; }
    kept() { # TEXT: the id of the kept request whose line has it, once there is one
        for _ in $(seq 60); do
            id=$(mayfly failures mayfly-test-replay | grep -m1 -- "$1" | cut -d' ' -f1)
            [ -z "$id" ] || break
            sleep 0.5
        done
        echo "${id:-none}"
    }
    mkdir "$work/fails"
    cat > "$work/fails/app.py" << 'PY'
import random, time
def handler(event, context):
    open("/tmp/left-by", "w").write(event["order"])
    if event["order"] == "early" and time.time() < event["from"]: raise ValueError("too early")
    if event["order"] == "chance": raise ValueError(random.random())
    return {"total": event["price"] * event["count"]}
PY
    is "the function that fails is made" "$(make mayfly-test-replay python3.13 app.handler "$work/fails" --memory-size 256 --timeout 8)" Active/Successful
    from=$(($(date +%s) + 30))
    call mayfly-test-replay "{\"order\":\"early\",\"from\":$from,\"price\":2,\"count\":3}"
    early=$(kept "too early")
    call mayfly-test-replay '{"order":"no-count","price":2}'
    is "a request fails" "$(out '.errorType + ": " + .errorMessage')" "KeyError: 'count'"
    code=$(kept KeyError)
    call mayfly-test-replay '{"order":"chance"}'
    chance=$(kept "ValueError: 0")
    call mayfly-test-replay '{"order":"one-more"}'
    is "it is kept, with its event" "$(mayfly event "$code")" '{"order":"no-count","price":2}'
    again=$(mayfly replay "$code" --times 3); ended=$?
    is "it fails the same way again, each time" "$ended $(grep -c '  the same  Unhandled  KeyError' <<< "$again") $(grep -o 'the same 3 of 3' <<< "$again")" "0 4 the same 3 of 3"
    is "each time in a machine of its own" "$(grep -o 'mch_[a-z0-9]*' <<< "$again" | sort -u | wc -l)" 4
    is "it is the code" "$(grep -c 'look at the code and the event' <<< "$again")" 1
    again=$(mayfly replay "$chance" --times 3); ended=$?
    is "one that failed by chance is told apart" "$ended $(grep -c 'did not come again' <<< "$again")" "1 1"
    while [ "$(date +%s)" -le "$from" ]; do sleep 1; done
    again=$(mayfly replay "$early" --times 2); ended=$?
    is "one that failed at its time does so later" "$ended $(grep -o 'the same 2 of 2' <<< "$again")" "0 the same 2 of 2"
    is "and it is the time" "$(grep -c 'it is the time it fails on' <<< "$again")" 1
    is "no more than three are kept" "$(mayfly failures mayfly-test-replay | grep -c mayfly-test-replay)" 3
    machine=$(mayfly open "$code" | grep -m1 -o 'mch_[a-z0-9]*')
    # shellcheck disable=SC2086
    is "its machine can be looked at" "$(${VX:-vx} machine exec "$machine" -- cat /tmp/left-by)" no-count
    is "and is gone when closed" "$(mayfly close)" "1 machines removed"
    sed -i 's/event\["count"\]/event.get("count", 1)/' "$work/fails/app.py"
    lambda update-function-code --function-name mayfly-test-replay --zip-file "$(zipped "$work/fails")" > /dev/null
    settled mayfly-test-replay > /dev/null
    again=$(mayfly replay "$code" --newest --times 2); ended=$?
    is "the new version is mended" "$ended $(grep -c '  answered  {"total": 2}' <<< "$again")" "0 2"
    again=$(mayfly replay "$code" --times 1)
    is "the old one still fails" "$(grep -o 'the same 1 of 1' <<< "$again")" "the same 1 of 1"
    lambda delete-function --function-name mayfly-test-replay > /dev/null
    is "nothing is kept of a removed function" "$(mayfly failures mayfly-test-replay)" "no failed request is kept"
    is "one that hangs is made" "$(make mayfly-test-replay python3.13 app.handler "$here/examples/shop" --memory-size 256 --timeout 4 --environment 'Variables={PYTHONFAULTHANDLER=1}')" Active/Successful
    call mayfly-test-replay '{"price":20,"slowly":true}'
    opened=$(mayfly open "$(kept 'timed out')")
    machine=$(grep -m1 -o 'mch_[a-z0-9]*' <<< "$opened")
    # A Python with a fault handler writes where it is when it is told to abort. It is the function's own process still.
    # shellcheck disable=SC2086
    ${VX:-vx} machine exec "$machine" -- sh -c "kill -ABRT $(sed -n 's/.*It is process \([0-9]*\).*/\1/p' <<< "$opened"); sleep 1"
    # shellcheck disable=SC2086
    is "a request that hung says where" "$(${VX:-vx} machine logs "$machine" 2>&1 | grep -c 'app.py", line .* in total')" 1
    mayfly close > /dev/null
    lambda delete-function --function-name mayfly-test-replay > /dev/null
}

[ $# -gt 0 ] || set -- python node plain standby hooks steady errors versions changes replay
# Each is a process group, to be stopped with all it started.
set -m
declare -A runs
for part; do
    (work=$all/$part; mkdir "$work"; "$part" > "$all/$part.said" 2>&1) < /dev/null &
    runs[$part]=$!
done
until [ -z "$(jobs -pr)" ] || [ $SECONDS -gt "${LIMIT:-600}" ]; do sleep 0.5; done
for part; do
    kill -0 "${runs[$part]}" 2> /dev/null || continue
    { echo "WRONG $part did not end in time"; ps -eo pgid=,etimes=,args= | awk -v g="${runs[$part]}" '$1 == g' | cut -c1-200; } >> "$all/$part.said"
    kill -- "-${runs[$part]}"
done
wait
for part; do echo "# $part"; cat "$all/$part.said"; done
passed=$(cat "$all"/*.said | grep -c '^ok') failed=$(cat "$all"/*.said | grep -c '^WRONG')
echo "$passed passed, $failed failed"
[ "$failed" = 0 ]
