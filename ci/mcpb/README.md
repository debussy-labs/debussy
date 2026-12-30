# Debussy for Claude Desktop

The [MCP bundle](https://github.com/modelcontextprotocol/mcpb) starts the installed
`debussy mcp --project DIR` command over standard input and output. Its version
tracks the launcher. The tools come from the selected Python environment.

## Build

From the repository root with Python and Node.js installed, validate the manifest
with the official MCPB CLI and build the archive.

```sh
npm exec --yes --package=@anthropic-ai/mcpb@2.1.2 -- mcpb validate ci/mcpb/manifest.json
python ci/mcpb/build.py
```

The unsigned `dist/debussy.mcpb` contains only the manifest and the Python entry
point. The build normalizes timestamps, permissions and line endings. It never
packages a project, local settings or the virtual environment.

## Install and verify

1. Install Debussy with the MCP and local warehouse extras in a virtual environment.
   From this checkout, run `uv pip install -e ".[mcp,nocloud]"`. Install any
   additional database drivers in the same environment.
2. Open the bundle in Claude Desktop. For **Python executable**, choose the path
   printed by `python -c "import sys; print(sys.executable)"` in the activated
   environment. For **Debussy project**, choose a trusted project directory or
   an existing empty directory.
3. Use the environment inherited by Claude Desktop for connection settings.
   Keep credentials out of chat, project files and launch arguments.
4. In an empty directory, ask Claude to create a project, then an ingestion for
   a local SQLite connection ID. Review the generated files and plan. Decline a
   run and check that the destination is unchanged. Approve a new run and check
   its status and the rows in DuckDB. Actions that need confirmation require a
   client with MCP form elicitation support.
