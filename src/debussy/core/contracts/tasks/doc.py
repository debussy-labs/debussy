"""A short Markdown description of a task, built from its action and params.

An orchestrator's UI shows it, so it says what the task does and where it runs (on
Airflow, the task's ``doc_md``, in its Docs tab).
"""

from debussy.core.contracts.actions import warehouse
from debussy.core.contracts.tasks.spec import TaskSpec

#: Params worth showing, in this order, with their labels.
_SHOWN = (
    ("source_uris", "from"),
    ("source_uri", "from"),
    ("storage_file_uri", "from"),
    ("source_type", "source"),
    ("database", "database"),
    ("output_uri", "to"),
    ("table", "table"),
    ("destination_table", "to"),
    ("destination_uris", "to"),
    ("destination_type", "destination"),
    ("destination_uri", "destination"),
    ("rdbms_type", "database type"),
    ("table_name", "to table"),
    ("partition", "partition"),
    ("write_mode", "write mode"),
    ("create_mode", "create mode"),
    ("format", "format"),
)
#: Params shown as a code block.
_CODE = (("sql", "sql"), ("query", "sql"))


def task_doc(spec: TaskSpec) -> str:
    """The Markdown description of ``spec``."""
    if not spec.is_named_action:
        name = getattr(spec.action, "__qualname__", repr(spec.action))
        return f"Runs the Python function `{name}`."
    title = f"**{spec.action}**"
    if spec.action.startswith("warehouse.") and warehouse.configured_warehouse():
        title += f" on `{warehouse.configured_warehouse()}`"
    lines = [title, ""]
    for key, label in _SHOWN:
        value = spec.params.get(key)
        if value in (None, "", [], ()):
            continue
        if isinstance(value, list | tuple):
            value = ", ".join(str(item) for item in value)
        lines.append(f"- {label}: `{value}`")
    for key, language in _CODE:
        value = spec.params.get(key)
        if value:
            lines += ["", f"```{language}", str(value).strip(), "```"]
    return "\n".join(lines).rstrip() + "\n"
