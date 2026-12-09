# changelog.d

Each change that a user can see adds one fragment here, `changelog.d/<slug>.md`. The
slug is any short name without spaces, such as `clean-frees-disk.md`.

```md
fixed
**A retried check no longer fails at once with `missing but already registered worktree`.**
The killed attempt left its worktree registered in the host's repo cache. A check now
clears its own worktree path, so a retry starts clean.
```

- Line 1 is the category: `added`, `changed` or `fixed`.
- Line 2 is one bold line that says what the user sees.
- The lines after it are optional detail. Write them for the user, not the reviewer.

`scripts/release.sh` rolls the fragments into `CHANGELOG.md` under the release's
heading, grouped as Added, Changed and Fixed, and deletes them. CI fails a pull request
that adds no fragment. For a change nobody sees (CI, tests, refactors), label the pull
request `no-changelog` or end a commit message with the trailer `Changelog: none`.

Check the fragments locally with `scripts/changelog.sh lint`, and preview the release
section with `scripts/changelog.sh render`.
