#!/usr/bin/env bash
# Give worktree cleanup fixtures a complete view of their own processes on Linux CI.
set -euo pipefail

if (( EUID == 0 || $# == 0 )); then
    printf '%s\n' 'Usage: run-ci-with-private-proc.sh COMMAND [ARG ...] as a non-root CI user' >&2
    exit 2
fi

runner_user=$(id -un)
runner_gid=$(id -g)
build_env=CARGO_HOME,RUSTUP_HOME,CARGO_TARGET_DIR,CARGO_BUILD_JOBS,CARGO_INCREMENTAL
build_env+=,CARGO_PROFILE_DEV_DEBUG,CARGO_PROFILE_TEST_DEBUG,CARGO_NET_OFFLINE
test_env=TMPDIR,PYTHONDONTWRITEBYTECODE,RUST_BACKTRACE,THREADLANE_BUILD_REVISION

# Use root only for namespace setup. Drop capabilities and prevent privilege
# gains on exec while preserving the runner's identity, directory, and toolchain.
exec /usr/bin/sudo -n --preserve-env="$build_env,$test_env" -- \
    /usr/bin/unshare --pid --fork --mount-proc --kill-child=SIGKILL -- \
    /usr/bin/setpriv --reuid="$EUID" --regid="$runner_gid" --init-groups \
    --inh-caps=-all --ambient-caps=-all --bounding-set=-all --no-new-privs \
    --pdeathsig keep -- \
    /usr/bin/env "HOME=$HOME" "USER=$runner_user" "LOGNAME=$runner_user" "PATH=$PATH" "$@"
