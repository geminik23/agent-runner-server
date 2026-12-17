#!/bin/sh
# This process never contacts a provider. Both interruption tests wait for its marker.
set -eu
if [ "$1" = --version ]; then
    echo fixture-1
    exit 0
fi
cat >/dev/null
setsid sleep 90 &
child=$!
trap 'kill -TERM "$child"; wait "$child" || :; exit 130' TERM INT
echo "$PPID $$ $child" > /data/started.tmp
mv /data/started.tmp /data/started
wait "$child"
exit 1
