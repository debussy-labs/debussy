"""Project boundaries and the messages visible to the assistant."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from debussy.cli.mcp import commands, project


@pytest.mark.parametrize(
    "text",
    [
        "password: private",
        "name: ${OTHER_KEY}",
        "url: https://somebody@example.invalid",
        "connection: file:outside",
        "value: ${DEBUSSY__CONNECTION__SHOP_DB}",
        "a: &x [1,2]\nb: *x",
        "[1,2]",
        "key: [",
        '"pass\\x77ord": value',
    ],
)
def test_rejected_documents(text):
    with pytest.raises(ValueError, match="YAML") as error:
        project.document(text)
    assert text not in str(error.value)


@pytest.mark.parametrize(
    "value", ["--force", "../../bad", "/tmp", "a/b", "a\\b", "a..b"]
)
def test_names_cannot_be_paths_or_flags(tmp_path, value):
    with pytest.raises(ValueError, match="identifier"):
        project.project_file(tmp_path, value)
    with pytest.raises(ValueError, match="identifier"):
        project.project_file(tmp_path, "good", value)


def test_links_and_parent_environment(tmp_path):
    (tmp_path / "environment.yaml").write_text("{}")
    root = tmp_path / "shop"
    root.mkdir()
    with pytest.raises(ValueError, match="Create a project"):
        project.environment(root)
    (root / "pipelines").symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(ValueError, match="links"):
        project.project_file(root, "orders")
    with pytest.raises(ValueError, match="in the project"):
        project.safe_path(root, "..")
    with pytest.raises(ValueError, match="small project file"):
        project.read(root)


HEADER = "composition_type: rdbms_ingestion\nname: sales\npipeline: {id: sales}\n"


def test_table_definitions_belong_to_the_same_pipeline(tmp_path):
    (tmp_path / "environment.yaml").write_text("{}")
    file = project.project_file(tmp_path, "shop")
    file.parent.mkdir(parents=True)
    file.write_text(HEADER + "movements: [wrong]")
    with pytest.raises(ValueError, match="movement"):
        project.snapshot(tmp_path, "shop")
    file.write_text(
        HEADER + "movements: [{name: orders, raw_table_definition: ../other.yaml}]"
    )
    with pytest.raises(ValueError, match="this pipeline"):
        project.snapshot(tmp_path, "shop")


@pytest.mark.parametrize(
    "output",
    [
        b"not JSON",
        b'{"password":"private"}',
        b'{"name":"ok","error":"private","message":"private"}',
    ],
)
def test_command_output(monkeypatch, tmp_path, output):
    (tmp_path / "environment.yml").write_text("{}")
    process = SimpleNamespace(
        stdout=SimpleNamespace(read=AsyncMock(side_effect=[output, b""])),
        wait=AsyncMock(return_value=1),
        returncode=1,
    )
    create = AsyncMock(return_value=process)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", create)
    result = asyncio.run(commands.command(tmp_path, "validate", "--json"))
    assert "private" not in json.dumps(result)
    assert result["exit_code"] == 1
    assert result["ok"] is False
    assert create.call_args.kwargs["stderr"] == asyncio.subprocess.DEVNULL


def test_replacement_requires_the_current_reviewed_file(tmp_path):
    path = tmp_path / "composition.yaml"
    project.replace(path, None, "name: initial")
    with pytest.raises(ValueError, match="file changed"):
        project.replace(path, "name: stale", "name: second")
    assert path.read_text() == "name: initial"
    project.replace(path, "name: initial", "name: second")
    assert path.read_text() == "name: second"
    assert list(tmp_path.iterdir()) == [path]


def test_projected_data_excludes_paths_messages_and_new_fields():
    data = {
        "resources": [{"state": "missing", "name": "private", "future": "private"}],
        "problems": [{"task_id": "copy", "message": "private"}],
    }
    assert commands._public(data) == {
        "resources": [{"state": "missing"}],
        "problems": [{"task_id": "copy"}],
    }


def test_new_column_diagnostics_hide_driver_details():
    data = {"new_columns_error": "cannot describe private_table: denied"}
    assert commands._public(data) == {
        "new_columns_error": "Check the configured connection and permissions locally"
    }


def test_timeout_reaps_process(tmp_path, monkeypatch):
    from unittest.mock import Mock

    process = SimpleNamespace(
        stdout=None,
        wait=lambda: asyncio.sleep(5),
        returncode=None,
        kill=Mock(),
        communicate=AsyncMock(),
    )
    monkeypatch.setattr(
        asyncio, "create_subprocess_exec", AsyncMock(return_value=process)
    )
    assert (
        "timed out"
        in asyncio.run(commands.command(tmp_path, "new", "project", timeout=0))["error"]
    )
    process.kill.assert_called_once()
    process.communicate.assert_awaited_once()


def test_refused_or_unsupported_confirmation():
    pytest.importorskip("mcp")
    from debussy.cli.mcp.server import _confirm

    ctx = SimpleNamespace(elicit=AsyncMock(side_effect=RuntimeError("unsupported")))
    with pytest.raises(ValueError, match="elicitation"):
        asyncio.run(_confirm(ctx, "Run?"))
    answer = SimpleNamespace(action="accept", data=SimpleNamespace(approve=False))
    ctx.elicit = AsyncMock(return_value=answer)
    with pytest.raises(ValueError, match="declined"):
        asyncio.run(_confirm(ctx, "Run?"))


def test_active_and_failed_runs():
    pytest.importorskip("mcp")
    from debussy.cli.mcp.server import Runs

    async def exercise():
        runs = Runs()
        runs.id = "current"
        with pytest.raises(ValueError, match="Unknown"):
            runs.status("old")
        runs.task = asyncio.create_task(asyncio.sleep(0, result={"ok": False}))
        with pytest.raises(ValueError, match="active run"):
            runs.writable()
        assert runs.status("current")["state"] == "running"
        await runs.task
        assert runs.status("current")["state"] == "failed"
        runs.task = asyncio.create_task(asyncio.sleep(0))
        runs.task.cancel()
        await asyncio.gather(runs.task, return_exceptions=True)
        assert runs.status("current")["state"] == "failed"

    asyncio.run(exercise())


def test_server_binds_the_reviewed_options_and_rechecks_after_approval(
    tmp_path, monkeypatch
):
    pytest.importorskip("mcp")
    from mcp.server.fastmcp.exceptions import ToolError

    from debussy.cli.mcp import server

    root = tmp_path / "project"
    root.mkdir()
    env = root / "environment.yaml"
    env.write_text("warehouse: {}")
    app = server.make_server(root)
    invoked = []

    async def record(directory, *args, **kwargs):
        assert directory == root
        invoked.append(args)
        return {"ok": True}

    monkeypatch.setattr(server, "command", record)
    monkeypatch.setattr(server, "_confirm", AsyncMock())
    pipeline = {"pipeline": "sales"}
    day = {"logical_date": "2026-01-01", "data_interval_end": "2026-01-02"}
    path = project.project_file(root, "sales")

    async def exercise():
        with pytest.raises(ToolError, match="tool arguments") as error:
            await app.call_tool("read_file", {"pipeline": {"password": "dummy-marker"}})
        assert "dummy-marker" not in str(error.value)
        await app.call_tool("new_project", {})
        assert invoked[-1][:2] == ("new", "project")
        settings = dict(
            **pipeline, source="shop_db", start_date="2026-01-01", tables=["orders"]
        )
        with pytest.raises(ToolError, match="at least one"):
            await app.call_tool("new_pipeline", {**settings, "tables": []})
        await app.call_tool("new_pipeline", settings)
        assert "shop_db" in invoked[-1]
        reverse = dict(
            **pipeline,
            connection="dest",
            destination_type="sqlite",
            destination="sales.orders",
            table="raw.orders",
            start_date="2026-01-01",
        )
        await app.call_tool("new_reverse_etl", reverse)
        assert "reverse_etl_warehouse_to_rdbms" in invoked[-1]
        await app.call_tool(
            "write_file", dict(**pipeline, content=HEADER + "movements: []")
        )
        assert path.read_text() == HEADER + "movements: []"
        await app.call_tool("read_file", pipeline)
        for tool, params in [("new_pipeline", settings), ("new_reverse_etl", reverse)]:
            with pytest.raises(ToolError, match="new pipeline id"):
                await app.call_tool(tool, params)

        await app.call_tool("check_environment", {})
        assert invoked[-1] == ("env", "check", "--json")
        await app.call_tool("create_environment", {})
        assert invoked[-1] == ("env", "create", "--yes")
        await app.call_tool("validate", pipeline)
        assert invoked[-1] == ("validate", str(path), "--json")
        await app.call_tool("plan", pipeline)
        assert invoked[-1] == ("plan", str(path), "--json")
        await app.call_tool("check_schema", dict(**pipeline, strict=True))
        assert invoked[-1] == ("schema", "check", str(path), "--json", "--strict")

        for local in (False, True):
            _, run = await app.call_tool("run", dict(**pipeline, **day, local=local))
            await asyncio.sleep(0)
            _, result = await app.call_tool("run_status", {"run_id": run["run_id"]})
            assert result["state"] == "success"
            assert ("--local" in invoked[-1]) is local
        with pytest.raises(ToolError, match="end must be after"):
            await app.call_tool(
                "run", {**pipeline, **day, "logical_date": "2026-02-01"}
            )

        async def edit(ctx, message):
            env.write_text(env.read_text() + "\n# changed")

        before = len(invoked)
        monkeypatch.setattr(server, "_confirm", edit)
        with pytest.raises(ToolError, match="environment changed"):
            await app.call_tool("create_environment", {})
        with pytest.raises(ToolError, match="project changed"):
            await app.call_tool("run", dict(**pipeline, **day))
        assert len(invoked) == before

    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("yaml", "reason"),
    [
        ("composition_type: dbt_transformation", "RDBMS"),
        (HEADER + "ingestion_parameters: []", "movements"),
        (HEADER.replace("id: sales", "id: ../bad") + "movements: []", "identifier"),
        (
            HEADER
            + "movements: [{name: orders, extraction_query_from_temp: ../source.sql}]",
            "inline",
        ),
    ],
)
def test_unsupported_file_references(tmp_path, yaml, reason):
    (tmp_path / "environment.yaml").write_text("{}")
    path = project.project_file(tmp_path, "sales")
    path.parent.mkdir(parents=True)
    path.write_text(yaml)
    with pytest.raises(project.ProjectError, match=reason):
        project.snapshot(tmp_path, "sales")
