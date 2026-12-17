#!/usr/bin/env bash
# The check lock for scripts/check.sh, sourced by it. A mkdir lock holding the pid of the run that took it: two
# runs once shared one log, so a second run is refused rather than started. A lock whose pid is dead is stale and is
# taken over. The lock is shared by every worktree of the repo (it lives in the git common dir).
#
#   check_lock_acquire DIR   take DIR; 0 when taken, 2 when a live run holds it (its message is printed)
#   check_lock_release DIR   remove DIR when this process holds it

check_lock_acquire() {
    local dir="$1" held
    if mkdir "$dir" 2>/dev/null; then
        printf '%s\n' "$$" > "$dir/pid"
        return 0
    fi
    held="$(cat "$dir/pid" 2>/dev/null || true)"
    if [ -z "$held" ]; then
        sleep 1  # the holder may be between mkdir and writing its pid
        held="$(cat "$dir/pid" 2>/dev/null || true)"
    fi
    if [ -n "$held" ] && kill -0 "$held" 2>/dev/null; then
        printf 'check: another check.sh is running (pid %s); not starting\n' "$held"
        return 2
    fi
    rm -rf "$dir"  # stale: its pid is dead, or it never wrote one
    if mkdir "$dir" 2>/dev/null; then
        printf '%s\n' "$$" > "$dir/pid"
        return 0
    fi
    held="$(cat "$dir/pid" 2>/dev/null || true)"  # another run took the stale lock first
    printf 'check: another check.sh is running (pid %s); not starting\n' "$held"
    return 2
}

check_lock_release() {
    local dir="$1"
    if [ "$(cat "$dir/pid" 2>/dev/null || true)" = "$$" ]; then
        rm -rf "$dir"
    fi
}
