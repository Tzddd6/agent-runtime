#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
umask 077
mkdir -p run
exec 9>run/start.lock
flock 9
export DZH_SOCKET="${DZH_SOCKET:-$PWD/run/scheduler.sock}"
export DZH_TRACE="${DZH_TRACE:-$PWD/run/actions.jsonl}"
export DZH_DOCKER="${DZH_DOCKER:-docker}"
export DZH_SLOTS="${DZH_SLOTS:-2}"
binary="${DZH_BROKER_BINARY:-$PWD/target/release/examples/swe_tool}"
if [[ -s run/broker.pid ]] && [[ "$(readlink "/proc/$(cat run/broker.pid)/exe" || true)" == "$binary" && -S "$DZH_SOCKET" ]]; then
    echo "DZH already running (PID $(cat run/broker.pid))."
    exit 0
fi
if [[ -S "$DZH_SOCKET" ]]; then
    if python3 - "$DZH_SOCKET" <<'PY'
import socket, sys
with socket.socket(socket.AF_UNIX) as sock:
    sys.exit(0 if sock.connect_ex(sys.argv[1]) == 0 else 1)
PY
    then
        echo "An untracked listener is already serving $DZH_SOCKET" >&2
        exit 1
    fi
    rm -- "$DZH_SOCKET"
fi
nohup "$binary" > run/broker.log 2>&1 9>&- < /dev/null &
pid=$!
printf '%s\n' "$pid" > run/broker.pid
for attempt in $(seq 1 40); do
    if [[ -S "$DZH_SOCKET" ]]; then printf 'DZH PID %s, socket %s\n' "$pid" "$DZH_SOCKET"; exit 0; fi
    kill -0 "$pid" || { cat run/broker.log >&2; exit 1; }
    sleep .1
done
echo "DZH listener did not start" >&2
exit 1
