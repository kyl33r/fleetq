#!/bin/sh
# Package a built fleetq as a release bundle, the one layout release.yml and release.sh --local share.
#   scripts/package.sh TARGET TAG OUTDIR
# Writes OUTDIR/fleetq-TAG-TARGET.tar.gz (fleetq, README.md, LICENSE in a directory of that
# name) and its .sha256, from target/TARGET/release/fleetq. Run from the repo root.
set -eu
[ $# -eq 3 ] || { sed -n '2,5p' "$0" >&2; exit 2; }
target=$1 tag=$2 out=$3
name=fleetq-$tag-$target
mkdir "$out/$name"
cp "target/$target/release/fleetq" README.md LICENSE "$out/$name/"
cd "$out"
tar -czf "$name.tar.gz" "$name"
if command -v shasum >/dev/null 2>&1; then shasum -a 256 "$name.tar.gz"; else sha256sum "$name.tar.gz"; fi >"$name.tar.gz.sha256"
rm -r "$name"
