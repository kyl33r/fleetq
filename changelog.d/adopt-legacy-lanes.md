added
**`fleetq adopt <dir> --repo <name>` registers lanes fleetq did not make.**
Each git checkout under the directory becomes an `adopted` workspace with owner
`unknown`, so GC and `clean` can archive it. Nothing is deleted or moved; lanes fleetq
already tracks keep their record; a lane in use is registered pinned. `--dry-run` shows
what would be adopted.
