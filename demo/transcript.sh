#!/bin/bash
# Deploys and calls one Python and one Node function with the AWS CLI and prints all of it, commands and answers. This
# made demo/transcript.txt. Needs what tests/acceptance.sh needs. usage: demo/transcript.sh > demo/transcript.txt
set -uo pipefail
here=$(cd "$(dirname "$0")/.." && pwd)
export AWS_PAGER=""
work=$(mktemp -d); trap 'rm -rf "$work"' EXIT
cp "$here/examples/python/app.py" "$here/examples/node/index.mjs" "$work"; cd "$work" || exit
runs() { printf '\n$ %s\n' "$1"; eval "$1" 2>&1; }
wait_for="until [ \"\$(aws lambda get-function-configuration --function-name NAME --query State --output text)\" != Pending ]; do sleep 1; done"

runs "aws --version"
runs "zip -q python.zip app.py; zip -q node.zip index.mjs"
for one in "python python3.13 app.handler" "node nodejs22.x index.handler"; do
    read -r name runtime handler <<< "$one"
    runs "aws lambda create-function --function-name $name --runtime $runtime --handler $handler --memory-size 256 --timeout 10 \\
    --role arn:aws:iam::000000000000:role/none --zip-file fileb://$name.zip"
    runs "${wait_for/NAME/$name}"
    runs "aws lambda get-function --function-name $name"
    for n in 1 2 3; do
        runs "aws lambda invoke --function-name $name --cli-binary-format raw-in-base64-out --payload '{\"name\": \"request $n\"}' answer.json; cat answer.json; echo"
    done
    runs "aws lambda invoke --function-name $name --log-type Tail --query LogResult --output text answer.json | base64 -d"
    runs "aws lambda delete-function --function-name $name"
done
runs "aws lambda list-functions"
