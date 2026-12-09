#!/bin/sh
# Install a fleetq release binary for this machine.
#   scripts/install.sh [vX.Y.Z|latest] [--dest DIR]
# Downloads the bundle for this OS and architecture, checks it against its .sha256 (the
# release's SHA256SUMS for releases older than v0.1.6) and stops on any mismatch, then
# replaces DIR/fleetq in one rename, keeping the old binary as DIR/fleetq.bak-<old version>.
# DIR defaults to ~/.local/bin.
set -eu

releases=${FLEETQ_RELEASES:-https://github.com/kyl33r/fleetq/releases}
version=latest
dest=$HOME/.local/bin

die() { echo "install: $*" >&2; exit 1; }
usage() { sed -n '2,7p' "$0" >&2; exit 2; }

while [ $# -gt 0 ]; do
  case $1 in
    --dest) [ $# -gt 1 ] || usage; dest=$2; shift ;;
    -h | --help) usage ;;
    latest | v[0-9]*) version=$1 ;;
    *) die "unknown argument $1" ;;
  esac
  shift
done

case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) target=aarch64-apple-darwin ;;
  Darwin-x86_64) target=x86_64-apple-darwin ;;
  Linux-x86_64) target=x86_64-unknown-linux-gnu ;;
  Linux-aarch64 | Linux-arm64) target=aarch64-unknown-linux-gnu ;;
  *) die "no release bundle for $(uname -s) $(uname -m)" ;;
esac

if [ "$version" = latest ]; then
  url=$(curl -fsSLI -o /dev/null -w '%{url_effective}' "$releases/latest") || die "cannot resolve the latest release"
  version=${url##*/}
  case $version in v[0-9]*) ;; *) die "cannot resolve the latest release (got $url)" ;; esac
fi

sha256() {
  if command -v shasum >/dev/null 2>&1; then shasum -a 256 "$1"; else sha256sum "$1"; fi | cut -d' ' -f1
}

tmp=$(mktemp -d)
staged=$dest/.fleetq.new.$$
trap 'rm -rf "$tmp" "$staged"' EXIT
name=fleetq-$version-$target
asset=$name.tar.gz
base=$releases/download/$version

curl -fsSL -o "$tmp/$asset" "$base/$asset" || die "cannot download $asset from $version"
if curl -fsSL -o "$tmp/sum" "$base/$asset.sha256" 2>/dev/null; then
  expected=$(awk '{ print $1; exit }' "$tmp/sum")
elif curl -fsSL -o "$tmp/SHA256SUMS" "$base/SHA256SUMS" 2>/dev/null; then
  expected=$(awk -v a="$asset" '$2 == a || $2 == "*" a { print $1; exit }' "$tmp/SHA256SUMS")
else
  die "$version publishes no checksum for $asset"
fi
case $expected in
  *[!0-9a-f]*) die "malformed checksum for $asset: '$expected'" ;;
esac
[ ${#expected} -eq 64 ] || die "no checksum for $asset in $version"
actual=$(sha256 "$tmp/$asset")
[ "$actual" = "$expected" ] || die "checksum mismatch for $asset: expected $expected, got $actual"
echo "install: $asset sha256 $actual ok"

tar -xzf "$tmp/$asset" -C "$tmp"
new=$("$tmp/$name/fleetq" --version) || die "the downloaded binary does not run"

mkdir -p "$dest"
cp "$tmp/$name/fleetq" "$staged"
chmod 755 "$staged"
if [ -e "$dest/fleetq" ]; then
  old=$("$dest/fleetq" --version 2>/dev/null | awk '{ print $2 }') || true
  cp -p "$dest/fleetq" "$dest/fleetq.bak-${old:-unknown}"
  echo "install: kept the old binary as $dest/fleetq.bak-${old:-unknown}"
fi
mv -f "$staged" "$dest/fleetq"
echo "install: $new at $dest/fleetq"
