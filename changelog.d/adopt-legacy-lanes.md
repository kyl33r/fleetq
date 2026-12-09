added
**`fleetq adopt <dir> --repo <name>` registers lanes fleetq did not make.**
Each git checkout under the repo's `lanes.root` that the registry lacks becomes an
`adopted` workspace with owner `unknown`, so GC and `clean` can archive it. Nothing is
deleted or moved; lanes fleetq already tracks keep their record; a lane in use is
registered pinned. `adopt` refuses a directory that is not the repo's `lanes.root`, or
that holds the home directory or the fleetq root, unless `--force` is given. `--dry-run`
shows what would be adopted.
A host needs fleetq v0.1.6 or later to read a registry that has adopted workspaces.
