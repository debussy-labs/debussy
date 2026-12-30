"""Start the local Model Context Protocol server only on request."""

from importlib.util import find_spec
from pathlib import Path

from debussy.cli.errors import EXIT_OK, CliError


def add_parser(commands) -> None:
    """Register the command without importing the optional SDK."""
    parser = commands.add_parser("mcp", help="serve a trusted project over MCP stdio")
    parser.add_argument(
        "--project", required=True, type=Path, help="trusted project or empty folder"
    )


def cmd_mcp(args, out) -> int:
    """The SDK owns stdout for the lifetime of the command."""
    root = args.project.resolve()
    if not root.is_dir():
        raise CliError("--project must name an existing folder")
    if find_spec("mcp") is None:
        raise CliError("Install debussy[mcp] to use debussy mcp")
    from debussy.cli.mcp.server import make_server

    make_server(root).run(transport="stdio")
    return EXIT_OK
