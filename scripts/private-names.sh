#!/usr/bin/env bash
# Fail when a tracked file, or a commit message on this branch, names something private.
#
#   scripts/private-names.sh check [BASE]   tracked files, and commit messages in BASE..HEAD
#                                           (default BASE: origin/main)
#
# The names live in a denylist OUTSIDE the repository, so the public repo never carries
# them: $FLEETQ_PRIVATE_DENYLIST, default ~/.config/fleetq/private-names.txt. One name
# per line, matched as a whole word, case-insensitive; blank lines and lines starting
# with # are skipped. Without the file (as in CI) the check passes with a notice.
#
# LICENSE is not scanned: copyright notices stay as the license requires.
set -euo pipefail

list=${FLEETQ_PRIVATE_DENYLIST:-$HOME/.config/fleetq/private-names.txt}

names() {
  grep -v -e '^[[:space:]]*#' -e '^[[:space:]]*$' "$list"
}

check() {
  local base=${1:-origin/main}
  if [[ ! -r $list ]]; then
    echo "private-names: no denylist at $list; skipped"
    return 0
  fi
  local patterns found=0
  patterns=$(mktemp)
  trap 'rm -f "$patterns"' RETURN
  names >"$patterns"
  if [[ ! -s $patterns ]]; then
    echo "private-names: the denylist at $list is empty; skipped"
    return 0
  fi
  # Report where, not what: the output may itself be pasted somewhere public.
  local hits
  hits=$(git grep -I -n -i -w -F -f "$patterns" -- . ':(exclude)LICENSE' | cut -d: -f1,2 || true)
  if [[ -n $hits ]]; then
    echo "private-names: tracked files name something on the denylist, at:"
    printf '  %s\n' $hits
    found=1
  fi
  if git rev-parse --verify -q "$base" >/dev/null; then
    local sha
    for sha in $(git rev-list "$base..HEAD"); do
      if git log -1 --format=%B "$sha" | grep -q -i -w -F -f "$patterns"; then
        echo "private-names: commit $(git log -1 --format=%h "$sha") has a message that names something on the denylist"
        found=1
      fi
    done
  else
    echo "private-names: no $base here; commit messages not checked"
  fi
  if [[ $found == 1 ]]; then
    echo "private-names: replace each with a generic name (<host-a>, <home>/..., a role)"
    return 1
  fi
  echo "private-names: ok ($(wc -l <"$patterns" | tr -d ' ') names)"
}

case "${1:-}" in
  check) shift; check "$@" ;;
  *) echo "usage: scripts/private-names.sh check [BASE]" >&2; exit 2 ;;
esac
