#!/bin/sh
# PID 1 starts this only inside the disposable, networkless test guest.
set -eu
export PATH=/bin:/usr/bin
[ "$(cat /proc/1/comm)" = systemd ]
[ "$(uname -r)" = "$(cat /release)" ]
sample=$(cat /sample)
echo "Guest $(uname -r): $sample"
cd /data

doctor() {
    su agent-runner -s /bin/sh -c "$1 agent-runner-server --config /data/config.json doctor --json $2" > /tmp/report
}
refusal() {
    if doctor "$1" "$2"; then echo "Unexpected acceptance: $3"; exit 1; fi
    jq -e --arg reason "$3" '(.ok == false) and any(.checks[]; .reason == $reason)' /tmp/report >/dev/null || {
        cat /tmp/report; exit 1;
    }
    echo "Expected refusal: $3"
}

# A handle outside the workspace must be harmless. An alias hiding a nested one is not.
touch /tmp/netns
mount -o bind /proc/1/ns/net /tmp/netns
grep -q ' /tmp/netns .* - nsfs ' /proc/self/mountinfo
doctor '' '--profile dummy'
mkdir /alias
mount -o bind work /alias
touch work/inside
mount -o bind /proc/1/ns/net /alias/inside
refusal '' '--profile dummy' invalid_workspace
umount /alias/inside
umount /alias
doctor '' '--profile dummy'

if [ "$sample" = delegated ]; then
    refusal '' '' group_flag_rejected
    refusal 'AGENT_RUNNER_CGROUP_V2=1' '' cgroup_unavailable
    systemctl start filtered.service
    # Permit leaf creation, but not migration through the common ancestor's cgroup.procs.
    parent=/sys/fs/cgroup/system.slice/check.service
    chown 1000:1000 "$parent"
    su agent-runner -s /bin/sh -c '
        set -e
        cd /sys/fs/cgroup/system.slice/check.service
        test ! -w cgroup.procs
        mkdir probe
        echo 1 > probe/cgroup.kill
        rmdir probe
    '
    # A pre-exec join error can close the handshake before the parent collects the ack.
    if doctor 'AGENT_RUNNER_CGROUP_V2=1' '--probe'; then exit 1; fi
    jq -er '
        select(.ok == false and any(.checks[]; .profile == "worker" and .reason == "supervision_failed")) |
        .checks[] | select(.check == "supervision") |
        select((.status == "failed" and .reason == "cgroup_join_failed") or
               (.status == "unknown" and .reason == "identity_handshake_failed")) | .reason
    ' /tmp/report
    chown 0:0 "$parent"
else
    doctor '' ''
    jq -e '.ok and any(.checks[]; .check == "supervision" and .status == "ok" and .reason == null)' /tmp/report >/dev/null
fi
systemctl start tests.service
systemctl start agent-runner.service

header="Authorization: Bearer local.$(cat client-secret)"
api=http://127.0.0.1:48001/v1
get() { wget -T 3 -qO - --header "$header" "$api/$1"; }
ready() {
    for _ in $(seq 1 80); do
        if get agents >/tmp/agents 2>/dev/null && jq -e '.profiles | length == 2' /tmp/agents >/dev/null; then return; fi
        sleep .2
    done
    echo 'No authenticated response after service start'; exit 1
}
submit() {
    body="{\"profile_id\":\"$1\",\"workspace_id\":\"$2\",\"idempotency_key\":\"$3\",\"input\":{\"request\":\"test\"}}"
    wget -T 5 -qO /tmp/receipt --header "$header" --header 'Content-Type: application/json' --post-data "$body" "$api/runs"
    jq -er '.run_id' /tmp/receipt
}

ready
for mode in restart crash; do
    echo "Checking $mode"
    rm -f started
    run=$(submit worker work "$mode")
    jq -e '.replay == false' /tmp/receipt >/dev/null
    for _ in $(seq 1 80); do
        if [ -s started ]; then break; fi
        sleep .1
    done
    read -r helper leader child < started
    daemon=$(systemctl show -p MainPID --value agent-runner.service)
    [ "$(readlink /proc/"$daemon"/exe)" = /bin/agent-runner-server ]
    [ "$(readlink /proc/"$helper"/exe)" = /bin/agent-runner-cli-helper ]
    [ -d "/proc/$leader" ] && [ -d "/proc/$child" ] || exit 1
    if [ "$mode" = restart ]; then
        systemctl restart agent-runner.service
    else
        # Stop both first so neither can finish a graceful handoff during the test.
        kill -STOP "$daemon" "$helper"
        kill -KILL "$helper" "$daemon"
    fi
    ready
    systemctl is-active --quiet agent-runner.service
    [ "$(systemctl show -p MainPID --value agent-runner.service)" != "$daemon" ]
    for pid in "$helper" "$leader" "$child"; do [ ! -e "/proc/$pid" ]; done
    replay=$(submit worker work "$mode")
    [ "$replay" = "$run" ]
    jq -e '.replay == true' /tmp/receipt >/dev/null
    get "runs/$run/evidence" > /tmp/evidence
    get operations/profiles > /tmp/profiles
    jq -e '.profiles[] | select(.profile_id == "worker")' /tmp/profiles > /tmp/profile
    if [ "$mode" = restart ]; then
        jq -e '.state == "interrupted" and .evidence.cleanup == "settled"' /tmp/evidence
        jq -e '.capacity.held == 0 and .realm_restricted == false' /tmp/profile
    else
        jq -e '.state == "interrupted" and .evidence.cleanup == "uncertain"' /tmp/evidence
        jq -e '.capacity.held == 1 and .capacity.quarantined == 1 and .workspace_id_held and .realm_restricted' /tmp/profile
    fi
    peer=$(submit dummy scratch "peer-$mode")
    for _ in $(seq 1 80); do
        get "runs/$peer/evidence" > /tmp/peer
        if jq -e '.availability == "available"' /tmp/peer >/dev/null; then break; fi
        sleep .1
    done
    if [ "$mode" = restart ]; then
        jq -e '.state == "succeeded"' /tmp/peer
    else
        jq -e '.state == "timed_out" and .evidence.phase == "queue" and .evidence.dispatch == "proven_unstarted"' /tmp/peer
    fi
done
systemctl stop agent-runner.service
[ -d /sys/fs/cgroup/system.slice ]
[ -z "$(find /sys/fs/cgroup/system.slice -name 'runner-*')" ]
echo "CHECK_FINISHED $sample"
