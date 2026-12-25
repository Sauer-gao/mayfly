#!/bin/bash
# Checks that what people use with Lambda works with mayfly as it is: boto3, and Terraform with its AWS provider.
# Needs terraform, python3 with boto3, and aws, and in the environment what tests/acceptance.sh reads.
set -uo pipefail
here=$(cd "$(dirname "$0")/.." && pwd)
base=${AWS_ENDPOINT_URL_LAMBDA:?}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export AWS_PAGER="" TF_IN_AUTOMATION=1 TF_INPUT=0 TF_VAR_endpoint=$base
wrong=0
is() { # WHAT GOT WANTED
    if [ "$2" = "$3" ]; then echo "ok    $1"
    else echo "WRONG $1"; echo "      got    $2"; echo "      wanted $3"; wrong=1; fi
}

echo "# $(python3 -c 'import boto3; print("boto3", boto3.__version__)')"
python3 - << 'PY' || wrong=1
import io, json, zipfile, boto3

code = io.BytesIO()
with zipfile.ZipFile(code, "w") as z:
    z.writestr("app.py", "import os\ndef handler(event, context): return [event, os.environ['STAGE']]\n")
aws, name = boto3.client("lambda"), "mayfly-test-boto3"

def says(event):
    answer = aws.invoke(FunctionName=name, Payload=json.dumps(event))
    return json.load(answer["Payload"])

def check(what, got, wanted):
    print(f"ok    {what}" if got == wanted else f"WRONG {what}\n      got    {got}\n      wanted {wanted}")
    assert got == wanted

aws.create_function(FunctionName=name, Runtime="python3.13", Handler="app.handler", Timeout=10, MemorySize=256,
                    Role="arn:aws:iam::000000000000:role/none", Code={"ZipFile": code.getvalue()},
                    Environment={"Variables": {"STAGE": "one"}})
aws.get_waiter("function_active_v2").wait(FunctionName=name, WaiterConfig={"Delay": 1, "MaxAttempts": 200})
check("boto3 makes a function and calls it", says({"a": 1}), [{"a": 1}, "one"])
aws.update_function_configuration(FunctionName=name, Environment={"Variables": {"STAGE": "two"}})
aws.get_waiter("function_updated_v2").wait(FunctionName=name, WaiterConfig={"Delay": 1, "MaxAttempts": 200})
check("changes it", says({}), [{}, "two"])
pages = aws.get_paginator("list_functions").paginate()
check("finds it", [f["FunctionName"] for page in pages for f in page["Functions"] if f["FunctionName"] == name], [name])
aws.delete_function(FunctionName=name)
try:
    aws.get_function(FunctionName=name)
    check("and removes it", "still there", "gone")
except aws.exceptions.ResourceNotFoundException:
    check("and removes it", "gone", "gone")
PY

echo "# $(terraform version | head -1), $(sed -n 's/.*source = "\(hashicorp.aws\)".*/\1/p' "$here/examples/terraform/main.tf")"
cp "$here"/examples/terraform/{main.tf,app.py} "$work"
tf() { terraform -chdir="$work" "$@" -no-color > "$work/said" 2>&1; }
greets() { aws lambda invoke --function-name greeter "$work/out" > /dev/null 2>&1; cat "$work/out"; }
fails() { tail -40 "$work/said"; }
tf init || fails
tf apply -auto-approve; is "terraform makes a function" $? 0
[ $wrong = 0 ] || fails
is "it answers" "$(greets)" '"hello from 256 MB"'
tf plan -detailed-exitcode; code=$?; is "what is there is what was asked for" $code 0
[ $code = 0 ] || fails
tf apply -auto-approve -var memory=512 -var greets=hi; is "terraform changes it in place" "$? $(grep -c '0 added, 1 changed, 0 destroyed' "$work/said")" "0 1"
[ $wrong = 0 ] || fails
is "it answers otherwise" "$(greets)" '"hi from 512 MB"'
sed -i 's/ from / with /' "$work/app.py"
tf apply -auto-approve -var memory=512 -var greets=hi; is "and so with its code" "$? $(grep -c '0 added, 1 changed, 0 destroyed' "$work/said")" "0 1"
is "it answers with the new code" "$(greets)" '"hi with 512 MB"'
tf destroy -auto-approve; is "terraform removes it" "$? $(aws lambda get-function --function-name greeter 2>&1 | grep -c ResourceNotFoundException)" "0 1"
exit $wrong
