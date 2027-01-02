"""The editors that each system has."""

from pathlib import Path

import pytest

from debussy.interface.gui.pages.files import editors
from debussy.interface.gui.pages.files.editors import Editor


@pytest.fixture
def system(monkeypatch):
    def choose(name):
        monkeypatch.setattr(editors, "MACOS", name == "macos")
        monkeypatch.setattr(editors, "WINDOWS", name == "windows")

    return choose


def test_on_macos(system, tmp_path, monkeypatch):
    system("macos")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    app = tmp_path / "Applications/Visual Studio Code.app"
    app.mkdir(parents=True)
    found = {editor.name: editor for editor in editors.installed_editors()}
    # The machine may have one for every user, which comes first.
    path = found["Visual Studio Code"].path
    assert path.name == "Visual Studio Code.app"
    assert found["Visual Studio Code"].command(Path("a.yaml")) == (
        "/usr/bin/open",
        ["-a", str(path), "a.yaml"],
    )


def test_on_windows(system, tmp_path, monkeypatch):
    system("windows")
    for variable in ("LOCALAPPDATA", "PROGRAMFILES"):
        monkeypatch.setenv(variable, str(tmp_path / variable))
    monkeypatch.delenv("SYSTEMROOT", raising=False)
    places = (
        "LOCALAPPDATA/Programs/Microsoft VS Code/Code.exe",
        "PROGRAMFILES/Microsoft VS Code/Code.exe",
        "PROGRAMFILES/Notepad++/notepad++.exe",
    )
    for place in places:
        (tmp_path / place).parent.mkdir(parents=True)
        (tmp_path / place).touch()
    # VS Code is there twice: for this user and for every one.
    assert editors.installed_editors() == [
        Editor("Visual Studio Code", tmp_path / places[0]),
        Editor("Notepad++", tmp_path / places[2]),
    ]


def test_on_linux(system, monkeypatch):
    system("linux")
    monkeypatch.setattr(
        editors.shutil, "which", lambda name: {"code": "/usr/bin/code"}.get(name)
    )
    code = Editor("Visual Studio Code", Path("/usr/bin/code"))
    assert editors.installed_editors() == [code]
    assert editors.editor_at(code.path) == code
    assert code.command(Path("a.yaml")) == (str(code.path), ["a.yaml"])
    assert editors.editor_at(Path("/opt/mine")) == Editor("mine", Path("/opt/mine"))
