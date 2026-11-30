#!/usr/bin/env bash
set -euo pipefail

# Keep the exact tests that need complete cwd evidence together for Cargo and
# Nextest. All other tests run with the runner's normal process view.
case ${1##*/} in
    threadlane_workers-*)
        private_tests=(
            git::maintenance::tests::interruption_after_checkout_removal_resumes_using_original_manifest
            git::maintenance::tests::inventory_and_cleanup_preserve_protected_occupied_dirty_and_uncertain_checkouts
            git::maintenance::tests::moved_branch_is_retained_after_interruption
            git::maintenance::tests::unmerged_base_is_refused_before_removal_and_can_be_retried
            git::maintenance::tests::untracked_empty_directories_and_special_files_are_not_cleanup_candidates
        )
        ;;
    worker_and_git_foundation-*)
        private_tests=(
            safe_cleanup_refuses_dirty_active_and_unexpected_branch_then_succeeds_when_clean
            source_repository_as_git_worktree_with_git_file_supported
        )
        ;;
    operations_integration-*)
        private_tests=(capabilities_tmux_readonly_descriptor_and_codegraph_owned_worktree_freshness)
        ;;
    *)
        exec "$@"
        ;;
esac

private_proc=(bash "${BASH_SOURCE[0]%/*}/run-ci-with-private-proc.sh")
if [[ ${2:-} == --exact ]]; then
    for test in "${private_tests[@]}"; do
        if [[ ${3:-} == "$test" ]]; then
            exec "${private_proc[@]}" "$@"
        fi
    done
elif [[ $# == 2 && $2 == --test-threads=1 ]]; then
    # Cargo packaging runs each complete test executable. Run the two disjoint
    # sets even when one fails, and report the first failure.
    skips=()
    for test in "${private_tests[@]}"; do
        skips+=(--skip "$test")
    done
    direct_status=0
    private_status=0
    "$@" "${skips[@]}" || direct_status=$?
    "${private_proc[@]}" "$@" --exact "${private_tests[@]}" || private_status=$?
    exit "$(( direct_status == 0 ? private_status : direct_status ))"
fi

exec "$@"
