"""Package the installed Debussy command's entry point for Claude Desktop."""

from pathlib import Path
from zipfile import ZipFile, ZipInfo

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def build(output: Path) -> None:
    """Include only the manifest and the same launcher as python -m debussy."""
    output.parent.mkdir(parents=True, exist_ok=True)
    files = {
        "manifest.json": HERE / "manifest.json",
        "server.py": ROOT / "src/debussy/__main__.py",
    }
    with ZipFile(output, "w") as bundle:
        for name, path in files.items():
            # Fixed timestamps, permissions and line endings for identical builds.
            entry = ZipInfo(name)
            entry.create_system = 3
            entry.external_attr = 0o100644 << 16
            bundle.writestr(entry, path.read_text(encoding="utf-8").encode("utf-8"))


if __name__ == "__main__":
    build(ROOT / "dist/debussy.mcpb")
