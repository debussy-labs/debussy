"""The optional stdio command, including the no-SDK installation."""

import sys

from debussy import cli


def test_missing_sdk(tmp_path, monkeypatch, capsys):
    monkeypatch.setitem(sys.modules, "mcp", None)
    assert cli.main(["mcp", "--project", str(tmp_path)]) == 2
    captured = capsys.readouterr()
    assert not captured.out
    assert "debussy[mcp]" in captured.err


def test_project_required(tmp_path, capsys):
    assert cli.main(["mcp", "--project", str(tmp_path / "absent")]) == 2
    assert "existing folder" in capsys.readouterr().err


def test_stdio_only(tmp_path, monkeypatch):
    import pytest

    pytest.importorskip("mcp")
    from debussy.cli.mcp import server

    seen = []
    monkeypatch.setattr(
        server.FastMCP, "run", lambda self, transport: seen.append(transport)
    )
    assert cli.main(["mcp", "--project", str(tmp_path)]) == 0
    assert seen == ["stdio"]
