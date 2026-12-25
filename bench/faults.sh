#!/bin/bash
# Counts what KVM did for one request of each function, from the fork's first instruction to its last: the page faults
# it took on the machine's memory, and its exits. Unlike a time, a count says the same on a slow computer.
#
# The counts come from KVM's tracepoints. (Its counters in debugfs sum over the machines there are, so they forget a
# machine that is gone, which is every machine here.) Run it as root on the worker, with nothing else running on it and
# no fork kept waiting (mayfly:standby=0).
# usage: bench/faults.sh ROUNDS NAME…     MAYFLY=http://127.0.0.1:9000
set -euo pipefail
rounds=$1 base=${MAYFLY:-http://127.0.0.1:9000}; shift
events=/sys/kernel/tracing/events/kvm
off() { for event in kvm_page_fault kvm_exit; do echo '!hist:keys=vcpu_id' > $events/$event/trigger; done; }
on() { for event in kvm_page_fault kvm_exit; do echo 'hist:keys=vcpu_id' > $events/$event/trigger; done; }
hits() { awk '/^ *Hits:/ { print $2 }' "$events/$1/hist"; }
trap 'off 2> /dev/null || true' EXIT
printf '%-20s %12s %12s\n' 'a request of' 'page faults' 'exits'
for name; do
    on
    for _ in $(seq "$rounds"); do curl -sS --noproxy '*' -o /dev/null "$base/_/$name/"; done
    sleep 1
    printf '%-20s %12d %12d\n' "$name" $(($(hits kvm_page_fault) / rounds)) $(($(hits kvm_exit) / rounds))
    off
done
