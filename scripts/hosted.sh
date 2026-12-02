#!/bin/sh
set -eu
# Both services share one Render instance; fail the instance if either exits.
export TASKFORGE_DEMO=true
/usr/local/bin/taskforge-api &
api=$!
/usr/local/bin/taskforge-worker &
worker=$!
shutdown() {
 trap '' TERM INT
 kill -TERM "$api" "$worker" 2>/dev/null || true
 wait "$api" || true
 wait "$worker" || true
}
trap 'shutdown; exit 0' TERM INT
while kill -0 "$api" 2>/dev/null && kill -0 "$worker" 2>/dev/null; do
 sleep 1
done
shutdown
exit 1
