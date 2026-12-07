"""The Markdown description of a task (``debussy.core.tasks.doc``)."""

from debussy.core import warehouse
from debussy.core.tasks import TaskSpec
from debussy.core.tasks.doc import task_doc


def test_a_warehouse_action_names_the_warehouse(monkeypatch):
    monkeypatch.setenv(warehouse.WAREHOUSE_TYPE_VARIABLE, "bigquery")
    monkeypatch.delenv(warehouse.DUCKDB_PATH_VARIABLE, raising=False)
    spec = TaskSpec(
        name="load",
        action=warehouse.LOAD,
        params={
            "table": "p.raw.t",
            "source_uris": ["gs://b/raw_vault/*.parquet"],
            "partition": "20060215",
            "write_mode": "truncate",
            "connection_id": "c",
        },
    )
    assert task_doc(spec) == (
        "**warehouse.load** on `bigquery`\n"
        "\n"
        "- from: `gs://b/raw_vault/*.parquet`\n"
        "- table: `p.raw.t`\n"
        "- partition: `20060215`\n"
        "- write mode: `truncate`\n"
    )


def test_sql_goes_in_a_code_block():
    spec = TaskSpec(
        name="to_db",
        action="rdbms.to_storage",
        params={"query": " SELECT 1 ", "output_uri": "gs://b/x"},
    )
    assert task_doc(spec) == (
        "**rdbms.to_storage**\n\n- to: `gs://b/x`\n\n```sql\nSELECT 1\n```\n"
    )


def test_a_python_callable():
    def log_input():
        pass

    spec = TaskSpec(name="log", action=log_input)
    assert "log_input" in task_doc(spec)
