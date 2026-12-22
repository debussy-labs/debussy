"""Guard for the code layout rules of the ``debussy`` package.

The rules, and why they exist, are in the Contributing Guide:
https://github.com/debussy-labs/debussy/wiki/Contributing-Guide#code-layout-rules

In short:

* a directory holds at most 15 items (modules and subpackages, ``__init__.py``
  aside); aim for 5 to 15;
* a package sits at most 4 levels below ``debussy``;
* a module has at most 600 lines; aim for 200 to 500, but the domain decides
  the cut, not the size;
* no module or package name repeats a name already in its import path
  (``debussy.pipeline.reverse_etl.movement``, not
  ``debussy.pipeline.reverse_etl.movement.reverse_etl``).

A failure names the offender. Split or rename it rather than raising a limit
here: the limits are the project's, agreed in the guide.
"""

from pathlib import Path

PACKAGE = Path(__file__).resolve().parents[1] / "src" / "debussy"

MAX_ITEMS = 15
MAX_LEVELS = 4
MAX_LINES = 600


def _has_code(path: Path) -> bool:
    """Whether the directory holds a module: a folder left with only
    ``__pycache__`` after a branch switch is not part of the layout."""
    return any(
        "__pycache__" not in module.relative_to(path).parts
        for module in path.rglob("*.py")
    )


def _packages() -> list[Path]:
    return sorted(
        path
        for path in [PACKAGE, *PACKAGE.rglob("*")]
        if path.is_dir() and path.name != "__pycache__" and _has_code(path)
    )


def _modules() -> list[Path]:
    return sorted(PACKAGE.rglob("*.py"))


def _items(package: Path) -> list[str]:
    return sorted(
        child.name
        for child in package.iterdir()
        if child.name not in ("__pycache__", "__init__.py")
        and ((child.is_dir() and _has_code(child)) or child.suffix == ".py")
    )


def _import_path(module: Path) -> list[str]:
    parts = list(module.relative_to(PACKAGE.parent).with_suffix("").parts)
    return parts[:-1] if parts[-1] == "__init__" else parts


def test_the_package_has_modules():
    assert len(_modules()) > 50


def test_the_package_is_the_only_one_in_src():
    """Beside it, or at the root, a package would be imported without being
    installed, or end up in the wheel."""
    root = PACKAGE.parents[1]
    assert _items(PACKAGE.parent) == ["debussy"]
    assert not _has_code(root / "debussy")


def _relative(path: Path) -> str:
    return str(path.relative_to(PACKAGE.parent))


def test_a_directory_holds_at_most_15_items():
    offenders = {
        _relative(package): len(_items(package))
        for package in _packages()
        if len(_items(package)) > MAX_ITEMS
    }
    assert not offenders, (
        f"Directories with more than {MAX_ITEMS} items (group them in "
        f"subpackages by domain): {offenders}"
    )


def test_a_package_sits_at_most_4_levels_below_debussy():
    offenders = [
        _relative(package)
        for package in _packages()
        if len(package.relative_to(PACKAGE).parts) > MAX_LEVELS
    ]
    assert not offenders, (
        f"Packages more than {MAX_LEVELS} levels below debussy (flatten "
        f"them): {offenders}"
    )


def test_a_module_has_at_most_600_lines():
    lines = {
        _relative(module): len(module.read_text(encoding="utf-8").splitlines())
        for module in _modules()
    }
    offenders = {name: n for name, n in lines.items() if n > MAX_LINES}
    assert not offenders, (
        f"Modules with more than {MAX_LINES} lines (split them by domain): {offenders}"
    )


def test_no_name_repeats_a_name_in_its_import_path():
    offenders = [
        ".".join(parts)
        for parts in map(_import_path, _modules())
        if len(set(parts)) != len(parts)
    ]
    assert not offenders, (
        "Modules or packages that repeat a name of their import path (name "
        f"them for what they add to their package): {offenders}"
    )


def test_the_provider_package_holds_kinds_of_providers():
    """``debussy/provider`` holds one package per kind of provider (cloud, platform, transfer...); each kind
    holds only provider packages, each in the entry points ``debussy.providers``."""
    from debussy.registry import entry_points, providers

    root = PACKAGE / "provider"
    loose = [name for name in _items(root) if not (root / name).is_dir()]
    assert loose == [], f"Modules loose in debussy/provider: {loose}"
    kinds = _items(root)
    found = []
    for kind in kinds:
        for name in _items(root / kind):
            assert (root / kind / name).is_dir(), (
                f"debussy/provider/{kind}/{name}: a kind holds only provider packages"
            )
            found.append(f"debussy.provider.{kind}.{name}")
    assert sorted(found) == sorted(
        entry.value
        for entry in entry_points.entries(providers.GROUP).values()
        if entry.dist.name == "debussy"
    )
