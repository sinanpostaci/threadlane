#!/usr/bin/env bash
set -euo pipefail

# These binaries check worktree occupancy. Other tests keep their normal process
# ancestry, including native endpoint fixtures that check their parent process.
case ${1##*/} in
    threadlane_workers-*|worker_and_git_foundation-*|operations_integration-*)
        # Listing tests does not run their occupancy checks.
        if [[ ${2:-} != --list ]]; then
            exec bash "${BASH_SOURCE[0]%/*}/run-ci-with-private-proc.sh" "$@"
        fi
        ;;
esac

exec "$@"
