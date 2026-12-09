#!/usr/bin/env bash
# The changelog.d fragment format, in one place. Runs under macOS's bash 3.2.
#   scripts/changelog.sh check BASE HEAD   CI: a change adds a fragment, or opts out
#   scripts/changelog.sh lint              every fragment in changelog.d is well formed
#   scripts/changelog.sh render            the fragments as CHANGELOG.md bullets under ### headings
#   scripts/changelog.sh section vX.Y.Z    that version's section of $CHANGELOG (CHANGELOG.md), header excluded
#   scripts/changelog.sh fragments         the fragment paths, one per line
set -euo pipefail

root=$(git rev-parse --show-toplevel)
categories="added changed fixed"

die() { echo "changelog: $*" >&2; exit 1; }

# Fragment paths relative to the repo root, one per line; slugs have no spaces.
fragments() {
  local f
  for f in "$root"/changelog.d/*.md; do
    [[ -e $f && $f != */README.md ]] && echo "changelog.d/${f##*/}"
  done
  return 0
}

lint() {
  local f category bold errors=
  for f in "$@"; do
    category=$(sed -n 1p "$root/$f")
    bold=$(sed -n 2p "$root/$f")
    case " $categories " in
      *" $category "*) ;;
      *) errors+="$f: line 1 must be one of: $categories (got '$category')"$'\n' ;;
    esac
    [[ $bold =~ ^\*\*.+\*\*$ ]] ||
      errors+="$f: line 2 must be one bold line, **what the user sees** (got '$bold')"$'\n'
  done
  [[ -z $errors ]] || die "malformed fragment"$'\n'"${errors%$'\n'}"
}

render() {
  local all category f matching first=1
  all=$(fragments)
  [[ -n $all ]] || die "changelog.d has no fragments"
  # shellcheck disable=SC2086 # one path per word
  lint $all
  for category in $categories; do
    matching=
    for f in $all; do
      [[ $(sed -n 1p "$root/$f") == "$category" ]] && matching+="$f "
    done
    [[ -n $matching ]] || continue
    ((first)) || echo
    first=0
    printf '### %s\n\n' "$(tr '[:lower:]' '[:upper:]' <<<"${category:0:1}")${category:1}"
    for f in $matching; do
      # The bold line opens the bullet; detail lines continue it, indented.
      tail -n +2 "$root/$f" | sed -e '/^[[:space:]]*$/d' -e '1s/^/- /' -e '2,$s/^/  /'
    done
  done
}

section() {
  local body
  body=$(awk -v tag="$1" '
    /^## / { if (found) exit; found = ($2 == tag); next }
    found && (started || NF) { started = 1; print }' "${CHANGELOG:-$root/CHANGELOG.md}")
  [[ -n $body ]] || die "CHANGELOG.md has no section for $1"
  printf '%s\n' "$body" # $(...) already dropped the trailing blank lines
}

check() {
  local base=$1 head=$2 added
  added=$(git -C "$root" diff --name-only --diff-filter=AM "$base...$head" -- 'changelog.d/*.md' |
    grep -v '^changelog.d/README.md$' || true)
  if [[ -n $added ]]; then
    # shellcheck disable=SC2086
    lint $added && printf 'changelog: fragment %s\n' $added
  elif [[ ",${PR_LABELS:-}," == *",no-changelog,"* ]]; then
    echo "changelog: no fragment; the PR is labelled no-changelog"
  elif git -C "$root" log --format='%(trailers:key=Changelog,valueonly)' "$base..$head" | grep -qix 'none'; then
    echo "changelog: no fragment; a commit says Changelog: none"
  else
    die "this change adds no changelog.d/<slug>.md fragment (format: changelog.d/README.md).
For a change nobody sees, label the PR no-changelog or add the commit trailer 'Changelog: none'."
  fi
}

case ${1:-} in
  check) (($# == 3)) || die "usage: check BASE HEAD"; check "$2" "$3" ;;
  lint)
    all=$(fragments)
    # shellcheck disable=SC2086
    [[ -z $all ]] || lint $all
    echo "changelog: $(grep -c . <<<"$all") fragments ok" ;;
  render) render ;;
  fragments) fragments ;;
  section) (($# == 2)) || die "usage: section vX.Y.Z"; section "$2" ;;
  *) sed -n '2,7p' "$0" >&2; exit 2 ;;
esac
