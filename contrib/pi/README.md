# Standalone Gortex extension for Pi and OmO

This extension calls the installed Gortex CLI directly. It does not register an
MCP server or require the `pi-gortex` npm package.

1. Start Gortex and track the repositories you want to query.
2. Add the absolute path to `cli-extension.mjs` to the `extensions` array in
   your Pi or OmO agent's `settings.json`. Remove any `npm:pi-gortex` package
   entry and any path loading the old extension. Run `/reload` or start a new
   session.
3. Run `/gortex-health` or ask the agent to use the native `gortex` tool.

The extension defaults to `~/.local/bin/gortex`. Set `GORTEX_BIN` to use a
different executable. It uses the current repository for graph operations;
`daemon_status` also works outside tracked repositories.

While a tool runs, the nine-dot animation shows its progress. The last frame
stays next to the result summary. Press Ctrl+O to expand the output. If Pi
exposes duplicate Gortex MCP tools, the extension hides them from the active
tool list and blocks calls to them without modifying MCP configuration.
