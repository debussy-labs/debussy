"""Drive a real child server with the official Python client."""

import asyncio
import json
import sqlite3
import sys

import pytest
import yaml


def test_empty_project_to_a_run(tmp_path):
    mcp = pytest.importorskip("mcp")
    duckdb = pytest.importorskip("duckdb")
    from mcp.client.stdio import stdio_client

    source = tmp_path / "shop.db"
    db = sqlite3.connect(source)
    db.executescript("CREATE TABLE orders(id INTEGER); INSERT INTO orders VALUES (42);")
    db.close()
    root = tmp_path / "shop"
    root.mkdir()
    parameters = mcp.StdioServerParameters(
        command=sys.executable,
        args=["-I", "-m", "debussy", "mcp", "--project", str(root)],
        env={
            "DEBUSSY__CONNECTION__CRM_DB": json.dumps(
                {"type": "sqlite", "path": str(tmp_path / "crm.db")}
            ),
            "DEBUSSY__CONNECTION__SHOP_DB": json.dumps(
                {"type": "sqlite", "path": str(source)}
            ),
        },
    )
    confirmations = []
    destination = tmp_path / "sales.db"

    async def elicit(context, params):
        confirmations.append(params.message)
        if len(confirmations) == 1 or "sales.exported" in params.message:
            return mcp.types.ElicitResult(action="decline")
        return mcp.types.ElicitResult(action="accept", content={"approve": True})

    async def exercise(client):
        async def call(tool, **params):
            response = await client.call_tool(tool, params)
            assert not response.isError, response.content
            assert str(source) not in str(response.content)
            return response.structuredContent

        await client.initialize()
        tools = {t.name for t in (await client.list_tools()).tools}
        assert "run_status" in tools
        assert (await call("new_project"))["ok"]
        assert (await call("check_environment"))["exit_code"] == 1
        denied = await client.call_tool("create_environment", {})
        assert denied.isError
        assert not (root / ".debussy").exists()
        assert (await call("create_environment"))["ok"]
        assert (await call("check_environment"))["ok"]
        settings = {
            "pipeline": "sales",
            "tables": ["orders"],
            "start_date": "2026-01-01",
        }
        missing = await call("new_pipeline", source="missing", **settings)
        assert missing["exit_code"] == 2
        assert (await call("new_pipeline", source="shop_db", **settings))["ok"]
        pipe = {"pipeline": "sales"}
        original = (await call("read_file", **pipe, definition="orders"))["yaml"]
        assert (
            await call(
                "write_file",
                **pipe,
                definition="orders",
                content=original + "\n# note\n",
            )
        )["ok"]
        assert (
            "# note" in (await call("read_file", **pipe, definition="orders"))["yaml"]
        )
        assert (await call("validate", **pipe))["ok"]
        assert (await call("check_schema", **pipe))["ok"]
        plan = await call("plan", **pipe)
        assert len(plan["result"]["tasks"]) == 8
        run = await call(
            "run", **pipe, logical_date="2026-01-01", data_interval_end="2026-01-02"
        )
        assert run["state"] == "running"
        while True:
            result = await call("run_status", run_id=run["run_id"])
            if result["state"] != "running":
                break
            await asyncio.sleep(0.1)
        assert result["state"] == "success"
        assert (
            await call(
                "new_reverse_etl",
                pipeline="back",
                table="debussy_raw.sqlite_shop_orders",
                destination_type="sqlite",
                connection="crm_db",
                destination="sales.exported",
                start_date="2026-01-01",
            )
        )["ok"]
        denied = await client.call_tool(
            "run",
            {
                "pipeline": "back",
                "logical_date": "2026-01-01",
                "data_interval_end": "2026-01-02",
                "local": True,
                "approve": True,
            },
        )
        assert denied.isError
        assert "sales.exported" in confirmations[-1]
        assert not destination.exists()
        db = sqlite3.connect(source)
        db.execute("ALTER TABLE orders ADD COLUMN extra TEXT")
        db.close()
        drift = await call("check_schema", **pipe, strict=True)
        assert drift["exit_code"] == 1
        assert drift["result"]["movements"][0]["new_columns"][0]["column"] == "extra"

        # A join still checks its result columns, but cannot identify omitted ones.
        composition = yaml.safe_load((await call("read_file", **pipe))["yaml"])
        composition["movements"][0]["extraction_query"] = (
            "SELECT a.id FROM orders a JOIN orders b ON a.id = b.id"
        )
        updated = await call("write_file", **pipe, content=yaml.safe_dump(composition))
        assert updated["ok"]
        joined = await call("check_schema", **pipe, strict=True)
        assert joined["ok"]
        assert joined["result"]["movements"][0]["new_columns_error"] == (
            "the query is not a plain SELECT from one table"
        )

    async def connect():
        async with (
            asyncio.timeout(120),
            stdio_client(parameters) as streams,
            mcp.ClientSession(*streams, elicitation_callback=elicit) as client,
        ):
            await exercise(client)

    asyncio.run(connect())
    assert len(confirmations) == 6
    with duckdb.connect(
        str(root / ".debussy/local/data/warehouse.duckdb"), read_only=True
    ) as con:
        assert con.execute(
            "SELECT id FROM debussy_raw.sqlite_shop_orders"
        ).fetchall() == [(42,)]
