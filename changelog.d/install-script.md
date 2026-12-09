added
**`scripts/install.sh [vX.Y.Z|latest] [--dest DIR]` installs a release binary and refuses one whose checksum does not match.**
It picks the bundle for the machine's OS and architecture, checks it against the
release's `.sha256` (or `SHA256SUMS` for older releases), and swaps it in with one rename,
keeping the old binary as `fleetq.bak-<old version>`. The default destination is
`~/.local/bin`.
