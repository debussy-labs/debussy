"""The files the local assistant can reach in a trusted Debussy project.

The client supplies pipeline ids and definition names, never a filesystem path.
Read YAML as data here, without resolving any environment references.
"""

import re
from pathlib import Path
from tempfile import NamedTemporaryFile

import yaml

from debussy.cli.new.pipeline import PIPELINE_FILE
from debussy.cli.new.project import PIPELINES_FOLDER
from debussy.cli.schema import DEFINITIONS_FOLDER
from debussy.core.local import ENVIRONMENT_FILE_NAMES

_MAX_BYTES = 256 * 1024
_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_.-]{0,127}")
_PRIVATE = re.compile(
    r"""(?ix)\bDEBUSSY__(?:CONNECTION|GCP|AWS|AZURE)__|
    \b(?:password|passwd|token|secret|api[_-]?key|private[_-]?key|credentials|
         access[_-]?key|client[_-]?secret|authorization|username|host|url)
    ["']?\s*[:=]|://[^\s/]+@|-----BEGIN\ .+PRIVATE\ KEY|\b(?:file|env):
    """
)
# Generated pipelines use these expressions. Do not expand arbitrary variables
# from the environment of the desktop client in a CLI child.
_VARIABLE = re.compile(r"\$\{([^}]*)\}")
_ALLOWED = re.compile(
    r"(?:DEBUSSY__(?:PIPELINE_FOLDER|REVERSE_ETL_DATASET|RAW_DATASET|TRUSTED_DATASET"
    r"|REFINED_DATASET|TEMP_DATASET)|[A-Za-z0-9_]+_WINDOW_(?:START|END))"
)
_TABLE_PATH = re.compile(
    r"\$\{DEBUSSY__PIPELINE_FOLDER\}/table_schemas/([\w.-]+)\.yaml"
)


class ProjectError(ValueError):
    """A diagnostic safe to return to the assistant."""


def name(value: object) -> str:
    """A single command argument that is safe as a file name or identifier."""
    if (
        not isinstance(value, str)
        or not _NAME.fullmatch(value)
        or ".." in value
        or value.endswith(".")
    ):
        raise ProjectError("Expected an identifier, without paths or options")
    return value


def safe_path(root: Path, *parts: str) -> Path:
    """Disallow links even if their current target is inside the project."""
    path = root
    for part in parts:
        path /= part
        if path.is_symlink() or (
            path.exists() and path.stat().st_nlink > 1 and path.is_file()
        ):
            raise ProjectError("Project files must not be links")
    if not path.resolve().is_relative_to(root):
        raise ProjectError("The file must be in the project")
    return path


def environment(root: Path) -> Path:
    """Do not fall back to a parent project or the launching shell's settings."""
    for file in ENVIRONMENT_FILE_NAMES:
        path = safe_path(root, file)
        if path.is_file():
            return path
    raise ProjectError("Create a project first")


def project_file(root: Path, pipeline: str, definition: str | None = None) -> Path:
    """A composition, or a named table definition in the same pipeline."""
    folder = (PIPELINES_FOLDER, name(pipeline))
    if definition is not None:
        return safe_path(root, *folder, DEFINITIONS_FOLDER, name(definition) + ".yaml")
    return safe_path(root, *folder, PIPELINE_FILE)


def check_text(text: str) -> None:
    """Reject inline connection settings, secret references and oversized files."""
    if (
        len(text.encode()) > _MAX_BYTES
        or _PRIVATE.search(text)
        or any(not _ALLOWED.fullmatch(key) for key in _VARIABLE.findall(text))
    ):
        raise ProjectError("Use a small YAML definition with connection ids only")


def document(text: str) -> dict:
    """Read a mapping without interpolating variables or following YAML aliases."""
    check_text(text)
    try:
        if any(isinstance(t, yaml.AliasToken) for t in yaml.scan(text)):
            raise ProjectError("YAML aliases are not supported")
        data = yaml.safe_load(text)
    except (yaml.YAMLError, RecursionError):
        raise ProjectError("Invalid YAML") from None
    if not isinstance(data, dict):
        raise ProjectError("Expected a YAML mapping")
    # Check parsed strings as well as raw text (including comments).
    try:
        check_text(yaml.safe_dump(data))
    except RecursionError:
        raise ProjectError("Definition too deeply nested") from None
    return data


def read(path: Path) -> str:
    """Only expose regular, bounded, unexpanded definitions."""
    if not path.is_file() or path.stat().st_size > _MAX_BYTES:
        raise ProjectError("Expected a small project file")
    text = path.read_text(encoding="utf-8")
    document(text)
    return text


def replace(path: Path, before: str | None, content: str) -> None:
    """Publish reviewed YAML atomically and reject edits made during confirmation."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as temporary:
        staged = Path(temporary.name)
        try:
            temporary.write(content.encode("utf-8"))
            temporary.close()
            if before is None:
                # Linking a complete file fails if another writer won the race.
                path.hardlink_to(staged)
            else:
                if read(path) != before:
                    raise ProjectError("The file changed. Review it again")
                staged.chmod(path.stat().st_mode & 0o777)
                staged.replace(path)
        finally:
            staged.unlink(missing_ok=True)


def check_home(root: Path) -> None:
    """Check the local directories used by env create and run before writing."""
    for subfolder in ("data", "runs"):
        safe_path(root, ".debussy", "local", subfolder)


def snapshot(root: Path, pipeline: str) -> tuple[str, ...]:
    """Capture exactly what needs review, including referenced table files."""
    content = read(project_file(root, pipeline))
    config = document(content)
    if config.get("composition_type") not in {
        "rdbms_ingestion",
        "reverse_etl_warehouse_to_rdbms",
        "reverse_etl_warehouse_to_storage",
    }:
        raise ProjectError("Use an RDBMS ingestion or reverse ETL pipeline")
    if not isinstance(config.get("pipeline"), dict) or not isinstance(
        config.get("movements"), list
    ):
        raise ProjectError("Use pipeline.id and movements in the current YAML format")
    name(config["pipeline"].get("id"))
    name(config.get("name"))
    files = [read(environment(root)), content]
    for movement in config["movements"]:
        if not isinstance(movement, dict):
            raise ProjectError("Expected a movement")
        name(movement.get("name"))
        query = str(movement.get("extraction_query_from_temp", "")).strip()
        if query.lower().endswith(".sql") and "\n" not in query:
            raise ProjectError("Write the reverse ETL query inline")
        if "raw_table_definition" in movement and not isinstance(
            movement["raw_table_definition"], dict
        ):
            match = _TABLE_PATH.fullmatch(str(movement["raw_table_definition"]))
            if not match:
                raise ProjectError("Use a table definition in this pipeline")
            files.append(read(project_file(root, pipeline, match[1])))
    return tuple(files)
