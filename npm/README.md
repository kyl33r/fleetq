# fleetq

One work queue for a fleet of coding agents across machines. This package downloads the
fleetq binary for your platform from the GitHub release (checksum verified) and runs it.

```sh
npx fleetq setup                         # binary, daemon at login, MCP for Claude Code / Codex
npx fleetq setup --agents ~/code/my-repo # also write the agents convention into that repo
npx skills add kyl33r/fleetq             # the agent skill
```

Docs: https://github.com/kyl33r/fleetq
