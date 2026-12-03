#!/usr/bin/env bash
set -euo pipefail

if (( $# == 0 )); then
    printf 'Usage: %s COMMAND [ARG ...]\n' "$0" >&2
    exit 2
fi

exec systemd-run --user --scope --quiet --expand-environment=no \
    --property='Delegate=cpu memory pids' -- bash -c '
        set -euo pipefail

        read -r membership < /proc/self/cgroup
        if [[ $membership != 0::/*.scope ]]; then
            printf "Expected a delegated cgroup v2 scope, got %s\n" "$membership" >&2
            exit 1
        fi
        scope="/sys/fs/cgroup${membership#0::}"
        controllers="+cpu +memory +pids"

        # Move the coordinator to a leaf before enabling the scope controllers.
        mkdir "$scope/coordinator" "$scope/workers"
        printf "%s\n" "$BASHPID" > "$scope/coordinator/cgroup.procs"
        printf "%s\n" "$controllers" > "$scope/cgroup.subtree_control"
        printf "%s\n" "$controllers" > "$scope/workers/cgroup.subtree_control"

        export AIOS_CGROUP_ROOT="$scope/workers"
        exec "$@"
    ' bash "$@"
