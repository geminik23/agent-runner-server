#!/bin/sh
set -eu
export PATH=/bin:/usr/bin
[ "$(id -u)" = 1000 ]
sample=$(cat /sample)
if [ "$1" = filtered ]; then
    if agent-runner-server --config /data/config.json doctor --json > /data/doctor.json; then exit 1; fi
    jq -e '(.ok == false) and any(.checks[]; .check == "supervision" and .reason == "cgroup_policy_unknown")' /data/doctor.json >/dev/null
    echo 'Expected refusal: cgroup_policy_unknown'
    exit 0
fi
if [ "$1" = probe ]; then
    agent-runner-server --config /data/config.json doctor --probe --json > /data/doctor.json
    jq -e --arg mode "$sample" '
        .ok and any(.checks[]; .check == "versions" and .profile == "worker" and .status == "ok") and
        any(.checks[]; .check == "supervision" and .status == "ok" and
            (if $mode == "delegated" then .reason == "delegated_cgroup_v2" else .reason == null end))
    ' /data/doctor.json >/dev/null
    echo "Verified supervision: $sample"
    exit 0
fi

one_test() {
    supervisor-tests --exact "$@" > /data/test.log 2>&1 || { cat /data/test.log; exit 1; }
    cat /data/test.log
    grep -Fq 'test result: ok. 1 passed; 0 failed;' /data/test.log
}

one_test cancellation_sends_selected_signal_to_the_owned_group
one_test deadline_escalates_when_the_child_ignores_the_graceful_signal
if [ "$sample" = delegated ]; then
    one_test --ignored delegated_leaf_cleans_detached_descendants_without_touching_another_run
fi
