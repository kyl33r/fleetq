added
**`fleetq submit --source <dir|revision>` ships a tree with the job, so it runs the same on whichever host it lands.**
A work tree ships what git would commit now (ignored files left out), any other
directory ships every file, and a git revision ships its commit's tree. The source is
packed at submit and the job starts in a fresh copy in its own directory on the host
that runs it, removed when the run ends. MCP `fleetq_submit` takes `source` too.
`fleetq status` shows what was shipped and its size.
