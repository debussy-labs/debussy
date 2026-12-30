# Use Debussy from a desktop assistant

A client that speaks the [Model Context Protocol](https://modelcontextprotocol.io/) can launch `debussy mcp` for one trusted project. The client sends requests over standard input and receives replies on standard output. No network port opens. A pipeline can still contact databases, storage or cloud services.

## Set up the server

Use a virtual environment with Python 3.11.5 or later. From this checkout, install the optional SDK and DuckDB, then find the absolute path of the installed command.

```sh
uv pip install -e ".[mcp,nocloud]"
command -v debussy
```

For Claude Desktop, [build and install the desktop bundle](../ci/mcpb/README.md). For a client configured with JSON, replace both absolute paths below. Choose an existing empty directory for a new project or a trusted Debussy project containing `environment.yaml` or `environment.yml`.

```json
{
  "mcpServers": {
    "debussy": {
      "command": "/path/to/venv/bin/debussy",
      "args": ["mcp", "--project", "/path/to/shop"]
    }
  }
}
```

Set connections in the server's environment before launching the client, as described in [Local runs](local.md#rdbms-ingestion-with-pandas). Give the assistant only the connection id. For example, `shop_db` uses `DEBUSSY__CONNECTION__SHOP_DB`. Keep secrets out of chat and YAML. Install any additional drivers in the same virtual environment.

## Try an ingestion

With a SQLite connection called `shop_db` and an `orders` table, ask the assistant

> Create a local project and an ingestion named sales for orders from shop_db. Start on 2026-01-01. Show me the schema check and the plan before running anything.

Review the generated files, including the extraction query. A missing local folder or schema on a new project can be expected. Review the environment check before deciding whether to create resources. Then ask for a local run from 2026-01-01 to 2026-01-02 and check its status.

| Tool | What it does |
| --- | --- |
| `new_project` | Creates a no-cloud project in the empty directory selected at startup. |
| `new_pipeline` | Writes a new ingestion for the selected tables, connection id and start date. |
| `new_reverse_etl` | Writes a template from a warehouse table to a database table. Review the result before running it. |
| `read_file`, `write_file` | Access `pipelines/<id>/composition.yaml` or `table_schemas/<definition>.yaml` under that pipeline. Give a definition name without the extension. |
| `check_schema` | Reports differences and new columns. With `strict`, new columns also fail the check. For a join, Debussy still checks the result columns and explains in `new_columns_error` why it cannot detect omitted source columns. |
| `validate`, `plan` | Check the pipeline or return a graph of tasks and dependencies. A split pipeline may have several workflows. |
| `check_environment`, `create_environment` | Check configured resources or create missing ones with approval. |
| `run`, `run_status` | Start a background run for a date interval and poll the latest run by id in this session. The default is `local: true`. |

The server uses [CLI exit codes](contract.md#exit-codes). Checks return `ok`, `exit_code` and selected JSON fields in `result`. Code 1 means the check found a problem. With code 2, inspect the project and connection settings locally. The server withholds raw diagnostic text and run summaries. Check commands have a 90-second timeout. Only one run can be active at a time. Keep the client open until it finishes.

## Permissions and limits

- Use a trusted client that presents MCP form elicitation to a person. Every run, file edit and `env create` needs separate approval. Clients without this support cannot perform those actions. Creating new files with `new` never forces an overwrite.
- Review the actual destinations. Even with `local: true`, a reverse ETL can write to an external database or storage account. Local storage and the warehouse use the project's `.debussy/local` regardless of the launcher's local home.
- The file tools accept plain YAML mappings up to 256 KiB. They reject links, aliases, inline connection settings and unsupported variable references. The server supports current-format `rdbms_ingestion` and reverse ETL pipelines, with inline SQL and inline or generated table definitions. Use the CLI directly for Python, dbt and synthetic pipelines.
- [Treat project files as code](../SECURITY.md#how-debussy-handles-credentials). The server restricts its file tools and command arguments. It does not sandbox SQL, templates or the installed providers. Use least-privilege connections and review the files in a trusted editor. Descriptions and tool results can contain private business information. Never use a folder containing unreviewed files or credentials.
