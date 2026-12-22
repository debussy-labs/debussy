"""The imports between the modules of ``debussy`` form a directed acyclic graph.

Two rules, from the Acyclic Dependencies Principle, so a change in one module does not
come back to it through the modules it uses:

* no module imports itself through other modules;
* a component imports only the components in the layers below it (``LAYERS``).

Every import counts, also the ones inside a function: a late import postpones a cycle,
it does not remove it. The modules the registries load by name (``declared``) are not
imports and do not count.

To fix a failure, move what both modules need to a module below them.
"""

import ast
from graphlib import CycleError, TopologicalSorter
from pathlib import Path

import pytest

PACKAGE = Path(__file__).resolve().parents[1] / "debussy"

#: The components, from the top layer to the bottom one. Two components of the same
#: layer do not import each other. A name covers the modules under it that no longer
#: name covers; the ones that end in ``.__init__`` cover that module only.
LAYERS = [
    ["debussy.__main__"],
    ["debussy.cli"],
    [
        "debussy.provider.cloud",
        "debussy.provider.platform",
        "debussy.provider.transfer",
    ],
    ["debussy.orchestrator.airflow"],
    ["debussy.orchestrator.local"],
    ["debussy.pipeline", "debussy.engine.pandas", "debussy.engine.dbt"],
    ["debussy.provider.connections"],
    ["debussy.provider.routing"],
    ["debussy.engine.spark"],
    ["debussy.engine.casts"],
    ["debussy.core"],
    # The registries: they name the packages, and import none.
    [
        "debussy.__init__",
        "debussy.engine.__init__",
        "debussy.orchestrator.__init__",
        "debussy.pipeline.__init__",
        "debussy.provider.__init__",
    ],
]


def _modules(package: Path) -> dict[str, Path]:
    """Module name -> its file. A package is named ``<package>.__init__``."""
    return {
        ".".join(path.relative_to(package.parent).with_suffix("").parts): path
        for path in package.rglob("*.py")
    }


def _imported_names(module: str, tree: ast.Module):
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            base = module.split(".")[: -node.level] if node.level else []
            base += node.module.split(".") if node.module else []
            yield from (".".join([*base, alias.name]) for alias in node.names)


def _resolve(name: str, modules: dict[str, Path]) -> str | None:
    """The module that ``name`` (a module, or a name inside one) comes from."""
    while name:
        for module in (name, f"{name}.__init__"):
            if module in modules:
                return module
        name = name.rpartition(".")[0]
    return None


def import_graph(package: Path) -> dict[str, set[str]]:
    """Module -> the modules of the same package it imports."""
    modules = _modules(package)
    graph = {}
    for module, path in modules.items():
        tree = ast.parse(path.read_text(encoding="utf-8"))
        found = {_resolve(name, modules) for name in _imported_names(module, tree)}
        graph[module] = found - {None, module}
    return graph


def _cycle(graph: dict[str, set[str]]) -> list[str]:
    """The modules of one cycle, each imported by the next; empty without one."""
    try:
        TopologicalSorter(graph).prepare()
    except CycleError as error:
        return error.args[1]
    return []


def _component(module: str) -> str | None:
    """The longest name in ``LAYERS`` that covers ``module``."""
    names = [
        name
        for layer in LAYERS
        for name in layer
        if module == name or module.startswith(f"{name}.")
    ]
    return max(names, key=len, default=None)


@pytest.fixture(scope="module")
def graph():
    return import_graph(PACKAGE)


def test_no_module_imports_itself_through_others(graph):
    cycle = _cycle(graph)
    assert not cycle, "Import cycle (each is imported by the next): " + " -> ".join(
        cycle
    )


def test_every_module_belongs_to_a_component(graph):
    assert len(graph) > 100
    loose = sorted(module for module in graph if _component(module) is None)
    assert not loose, f"Modules in no layer (add their component to LAYERS): {loose}"


def test_a_component_imports_only_the_layers_below(graph):
    level = {name: i for i, layer in enumerate(LAYERS) for name in layer}
    offenders = sorted(
        f"{module} -> {imported}"
        for module, targets in graph.items()
        for imported in targets
        if (source := _component(module)) != (target := _component(imported))
        and level[source] >= level[target]
    )
    assert not offenders, f"Imports of the same layer or of one above: {offenders}"


@pytest.mark.parametrize(
    "late_import",
    ["from pack.a import x", "from pack import a", "from .. import a", "import pack.a"],
)
def test_a_cycle_through_a_late_import_is_found(tmp_path, late_import):
    package = tmp_path / "pack"
    (package / "sub").mkdir(parents=True)
    (package / "a.py").write_text("from pack.sub.b import y\nx = 1\n")
    (package / "sub" / "b.py").write_text(f"def y():\n    {late_import}\n")
    assert set(_cycle(import_graph(package))) == {"pack.a", "pack.sub.b"}
