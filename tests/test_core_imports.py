"""Everything but the Airflow orchestrator must import without Airflow, a cloud SDK
or dbt.

Airflow-specific code lives in debussy.orchestrator.airflow, the Airflow side of each
provider included (debussy.orchestrator.airflow.integrations). The local orchestrator
(debussy.orchestrator.local), CLI and shipped pipelines import without Airflow.
Motifs describe their work with the orchestrator-neutral task contract
(debussy.core.contracts.tasks). Every other module has to import with Airflow
and the Google Cloud libraries blocked, even when they are installed: the base
install has neither. Modules that call Google Cloud import its client libraries
inside the functions that need them. The same goes for Qt, which only the modules that
draw the desktop app import: the rest of debussy.interface.gui is checked without it.
"""

import subprocess
import sys
from pathlib import Path

PACKAGE_ROOT = Path(__file__).resolve().parents[1] / "src" / "debussy"

# Modules that need Airflow.
AIRFLOW_ONLY_DIR = PACKAGE_ROOT / "orchestrator" / "airflow"

# Modules that need Qt (the extra `gui`).
GUI_DIR = PACKAGE_ROOT / "interface" / "gui"
QT_ONLY = {
    *(GUI_DIR / f"{name}.py" for name in ("app", "dialogs", "process", "settings")),
    *(GUI_DIR / f"{name}.py" for name in ("sidebar", "theme", "widgets", "window")),
    *(GUI_DIR / f"pages/{name}.py" for name in ("browser", "environment", "model")),
    *(GUI_DIR / f"pages/{name}.py" for name in ("columns", "modeler", "parts")),
    *(GUI_DIR / f"pages/{name}.py" for name in ("home", "pipeline", "tree")),
    *(
        GUI_DIR / f"pages/runs/{name}.py"
        for name in ("log", "page", "summary", "timeline")
    ),
    *(GUI_DIR / f"pages/files/{name}.py" for name in ("opening", "page", "panel")),
    *(GUI_DIR / f"pages/files/{name}.py" for name in ("code", "colors", "texts")),
    GUI_DIR / "schedule/editor.py",
    *(GUI_DIR / f"drawing/{name}.py" for name in ("steps", "tables", "view")),
}


def _needs_an_extra(path: Path) -> bool:
    return AIRFLOW_ONLY_DIR in path.parents or path in QT_ONLY


def _module_names():
    for path in sorted(PACKAGE_ROOT.rglob("*.py")):
        if path.name == "__main__.py" or _needs_an_extra(path):
            continue
        relative = path.relative_to(PACKAGE_ROOT.parent).with_suffix("")
        if path.name == "__init__.py":  # the package itself
            relative = relative.parent
        yield ".".join(relative.parts)


def test_core_modules_import_without_airflow_or_google_cloud():
    modules = list(_module_names())
    assert "debussy.core.model.composition" in modules
    assert "debussy.pipeline.reverse_etl.config" in modules
    assert "debussy.core.contracts.tasks.context" in modules
    assert "debussy.core.config.loading" in modules
    assert "debussy.interface.cli" in modules
    assert "debussy.interface.gui" in modules
    assert "debussy.interface.gui.jobs" in modules
    assert "debussy.interface.gui.window" not in modules
    assert "debussy.application.runs" in modules
    assert "debussy.orchestrator.local.service" in modules
    assert "debussy.orchestrator.airflow.dag.service" not in modules
    assert "debussy.orchestrator.airflow.integrations.gcp" not in modules
    assert "debussy.provider.cloud.gcp.bigquery.jobs" in modules
    assert "debussy.pipeline.data_ingestion.composition.rdbms_ingestion" in modules
    assert "debussy.pipeline.reverse_etl.motif.warehouse_query" in modules
    assert "debussy.pipeline.data_ingestion.motif.export_table" in modules

    script = (
        "import importlib, sys\n"
        "# Namespace package .pth files may load google.* at startup.\n"
        "before = set(sys.modules)\n"
        "# Imports of airflow, google and PySide6 raise ImportError.\n"
        "sys.modules['airflow'] = sys.modules['google'] = None\n"
        "sys.modules['PySide6'] = None\n"
        f"for name in {modules!r}:\n"
        "    importlib.import_module(name)\n"
        "leaked = sorted(m for m in set(sys.modules) - before "
        "if m.split('.')[0] in ('airflow', 'google') and sys.modules[m] is not None)\n"
        "assert not leaked, leaked\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
