changed
**`fleetq clean` reports the space the disk actually gained, beside its estimate, and what it kept in archives.**
The estimate counts files a workspace shares with others (hard links, APFS clones of a
package cache), so a clean could say 3.9 GiB freed while free space rose by 0.3 GiB. The
summary now reads `freed 0.30 GiB on disk, estimated 3.90 GiB`, then
`kept 1.20 GiB in archives` when lanes were archived. JSON adds `measured_freed_bytes`
(null when a host is too old to measure) and `archived_bytes`; `freed_bytes` is unchanged.
