#!/usr/bin/env bash
# Cut a fleetq release, or build its bundles when GitHub Actions cannot.
#   scripts/release.sh [--dry-run] [--branch B] X.Y.Z
#       Bump Cargo.toml and Cargo.lock, roll changelog.d into CHANGELOG.md, commit
#       "release: version X.Y.Z", tag vX.Y.Z and push the branch (main) and the tag.
#   scripts/release.sh --local [--dry-run] X.Y.Z
#       After the tag is pushed: build release.yml's bundles over ssh on a macOS host
#       ($FLEETQ_MAC_HOST) and a Linux host ($FLEETQ_LINUX_HOST), each an ssh destination,
#       from a clean clone of the tag, then create or update the GitHub release.
# --dry-run prints every change and command and changes nothing.
set -euo pipefail

repo=kyl33r/fleetq
mac_host=${FLEETQ_MAC_HOST:-}
linux_host=${FLEETQ_LINUX_HOST:-}
# The bundles --local builds on each host. aarch64-unknown-linux-gnu has no arm64 Linux host
# here, so only release.yml builds it.
mac_targets="aarch64-apple-darwin x86_64-apple-darwin"
linux_targets="x86_64-unknown-linux-gnu"
rust_image=docker.io/library/rust:1-bookworm

die() { echo "release: $*" >&2; exit 1; }
usage() { sed -n '2,9p' "$0" >&2; exit 2; }

dry_run=0 mode=cut branch=main version=
while (($#)); do
  case $1 in
    --dry-run) dry_run=1 ;;
    --local) mode=local ;;
    --branch) (($# > 1)) || usage; branch=$2; shift ;;
    -h | --help) usage ;;
    -*) die "unknown option $1" ;;
    *) [[ -z $version ]] || usage; version=$1 ;;
  esac
  shift
done
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "version must be X.Y.Z (got '${version}')"
tag=v$version
cd "$(git rev-parse --show-toplevel)"

# Prints the command in a dry run; runs it otherwise.
run() {
  if ((dry_run)); then printf 'would run:'; printf ' %q' "$@"; echo; else "$@"; fi
}

version_gt() {
  local IFS=. a b i
  read -ra a <<<"$1"
  read -ra b <<<"$2"
  for i in 0 1 2; do
    ((a[i] != b[i])) && { ((a[i] > b[i])); return; }
  done
  return 1
}

remote_tag() { git ls-remote --exit-code --tags origin "refs/tags/$tag" >/dev/null 2>&1; }

cut_release() {
  local refusals='' current notes rc=0
  add() { refusals+="  - $*"$'\n'; }

  current=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -1)
  [[ $(git symbolic-ref --quiet --short HEAD || echo detached) == "$branch" ]] ||
    add "HEAD is not on $branch (--branch overrides)"
  [[ -z $(git status --porcelain) ]] || add "the working tree is dirty"
  notes=$(scripts/changelog.sh render 2>&1) || add "${notes#changelog: }"
  ! git rev-parse --quiet --verify "refs/tags/$tag" >/dev/null || add "tag $tag already exists locally"
  remote_tag || rc=$? # 2: no such tag; any other failure: origin is unreachable
  case $rc in
    0) add "tag $tag already exists on origin" ;;
    2) ;;
    *) add "cannot list origin's tags (git ls-remote exit $rc)" ;;
  esac
  version_gt "$version" "$current" || add "$version is not greater than Cargo.toml's $current"
  [[ -z $refusals ]] || die "refusing to release $tag:"$'\n'"${refusals%$'\n'}"

  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  printf '%s\n' "$notes" >"$tmp/notes.md"
  awk -v v="$version" '
    /^\[/ { pkg = ($0 == "[package]") }
    pkg && !done && /^version = / { print "version = \"" v "\""; done = 1; next }
    { print }' Cargo.toml >"$tmp/Cargo.toml"
  # Cargo.lock records the crate's own version; editing it in place avoids a laptop build.
  awk -v v="$version" '
    prev == "name = \"fleetq\"" && /^version = / { print "version = \"" v "\""; n++; prev = ""; next }
    { print; prev = $0 }
    END { if (n != 1) exit 1 }' Cargo.lock >"$tmp/Cargo.lock" || die "Cargo.lock has no single fleetq package entry"
  awk -v head="## $tag ($(date +%F))" -v notes="$tmp/notes.md" '
    function section(line) { print head "\n"; while ((getline line < notes) > 0) print line; print "" }
    !done && /^## / { section(); done = 1 }
    { print }
    END { if (!done) { print ""; section() } }' CHANGELOG.md >"$tmp/CHANGELOG.md"

  for f in Cargo.toml Cargo.lock CHANGELOG.md; do
    diff -u --label "a/$f" --label "b/$f" "$f" "$tmp/$f" || true
  done
  ((dry_run)) || cp "$tmp/Cargo.toml" "$tmp/Cargo.lock" "$tmp/CHANGELOG.md" .
  # shellcheck disable=SC2046 # fragment paths have no spaces
  run git rm --quiet $(scripts/changelog.sh fragments)
  run git add Cargo.toml Cargo.lock CHANGELOG.md
  run git commit --quiet -m "release: version $version"
  run git tag -a "$tag" -m "fleetq $tag"
  run git push --atomic origin "HEAD:refs/heads/$branch" "refs/tags/$tag"
  ((dry_run)) || echo "release: pushed $tag; release.yml publishes it, or run scripts/release.sh --local $version"
}

# The script each build host runs: a clean clone of the tag, then a build and
# scripts/package.sh per target. Logs go to stderr; stdout is the work directory.
host_script() {
  local sha=$1 targets=$2 build
  cat <<EOF
set -euo pipefail
exec 3>&1 1>&2
export PATH=\$HOME/.cargo/bin:/opt/homebrew/bin:\$PATH
work=\$(mktemp -d "\${TMPDIR:-/tmp}/fleetq-release.XXXXXX")
git clone --quiet --depth 1 --branch $tag https://github.com/$repo.git "\$work/src"
cd "\$work/src"
[ "\$(git rev-parse HEAD)" = '$sha' ] || { echo "clone of $tag is not $sha"; exit 1; }
EOF
  for target in $targets; do
    build="cargo build --release --locked --target $target"
    case $target in
      *-apple-darwin) build="rustup target add $target && $build" ;;
      # A Linux host without a Rust toolchain gets one from rootless podman, installing nothing.
      *-linux-gnu) build="if command -v cargo >/dev/null; then $build; else podman run --rm -v \"\$PWD\":/src \
-v fleetq-cargo-registry:/usr/local/cargo/registry -w /src $rust_image $build; fi" ;;
    esac
    # shellcheck disable=SC2016 # $work expands on the host
    printf '%s\nscripts/package.sh %s %s "$work"\n' "$build" "$target" "$tag"
  done
  # shellcheck disable=SC2016
  echo 'echo "$work" >&3'
}

# Builds on one host and copies its bundles and their .sha256 files into $out.
build_on() {
  local host=$1 targets=$2 script work
  script=$(host_script "$sha" "$targets")
  if ((dry_run)); then
    printf '\n== %s builds %s\n%s\n' "$host" "$targets" "$script"
    work='<work dir>'
  else
    work=$(ssh -o BatchMode=yes "$host" "bash -c $(printf %q "$script")" | tail -1)
    [[ -n $work ]] || die "$host printed no work directory"
  fi
  run scp -q "$host:$work/fleetq-$tag-*" "$out/"
  run ssh -o BatchMode=yes "$host" rm -rf "$work"
}

build_local() {
  local rc=0 notes bundles mac linux
  [[ -n $mac_host ]] || die "set FLEETQ_MAC_HOST to the ssh destination of a macOS build host"
  [[ -n $linux_host ]] || die "set FLEETQ_LINUX_HOST to the ssh destination of a Linux build host"
  sha=$(git ls-remote origin "refs/tags/$tag^{}" | cut -f1) || rc=$?
  if [[ -z $sha ]]; then
    ((dry_run)) || die "tag $tag is not on origin (exit $rc); push it first"
    echo "release: $tag is not on origin yet; a real run refuses here" >&2
    sha="<sha of origin/$tag>"
  fi
  out=${FLEETQ_RELEASE_OUT:-$PWD/dist/$tag}
  run mkdir -p "$out"
  if ((dry_run)); then
    build_on "$mac_host" "$mac_targets"
    build_on "$linux_host" "$linux_targets"
    echo "would write $out/SHA256SUMS and create or update the $tag release"
    return 0
  fi

  # The hosts build in parallel; each one logs to $out/<host>.log.
  build_on "$mac_host" "$mac_targets" >"$out/$mac_host.log" 2>&1 &
  mac=$!
  build_on "$linux_host" "$linux_targets" >"$out/$linux_host.log" 2>&1 &
  linux=$!
  wait "$mac" || die "the $mac_host build failed; see $out/$mac_host.log"
  wait "$linux" || die "the $linux_host build failed; see $out/$linux_host.log"

  (cd "$out" && cat fleetq-"$tag"-*.tar.gz.sha256 >SHA256SUMS)
  notes=$(CHANGELOG=<(git show "$tag:CHANGELOG.md") scripts/changelog.sh section "$tag")
  bundles=("$out"/fleetq-"$tag"-*.tar.gz)
  if gh release view "$tag" --repo "$repo" >/dev/null 2>&1; then
    gh release upload "$tag" --repo "$repo" --clobber "${bundles[@]}" "$out"/*.sha256 "$out/SHA256SUMS"
  else
    gh release create "$tag" --repo "$repo" --title "$tag" --notes "$notes" \
      "${bundles[@]}" "$out"/*.sha256 "$out/SHA256SUMS"
  fi
  echo "release: uploaded ${#bundles[@]} bundles to $tag"
}

case $mode in
  cut) cut_release ;;
  local) build_local ;;
esac
