"""The DuckDB file when more than one process wants it."""

import subprocess
import sys
import textwrap

import pytest

pytest.importorskip("duckdb")

from duckdb import IOException

from debussy.provider.cloud import nocloud
from debussy.provider.cloud.nocloud.duckdb import connection

HOLDS = textwrap.dedent(
    """
    import sys, time, duckdb
    held = duckdb.connect(sys.argv[1])
    print("held", flush=True)
    time.sleep(float(sys.argv[2]))
    """
)


@pytest.fixture
def hold(tmp_path, monkeypatch):
    """Another process that keeps the file open for some seconds."""
    path = tmp_path / "warehouse.duckdb"
    monkeypatch.setenv(nocloud.WAREHOUSE_VARIABLE, str(path))
    started = []

    def start(seconds):
        process = subprocess.Popen(
            [sys.executable, "-c", HOLDS, str(path), str(seconds)],
            stdout=subprocess.PIPE,
            text=True,
        )
        started.append(process)
        assert process.stdout.readline() == "held\n"

    yield start
    for process in started:
        process.kill()
        process.communicate()


def test_a_task_waits_for_the_file(hold, caplog):
    hold(0.5)
    with caplog.at_level("INFO"), connection.connect() as found:
        assert found.execute("SELECT 1").fetchone() == (1,)
    assert caplog.text.count("Waiting for another program to close") == 1


@pytest.mark.parametrize("read_only", [True, False])
def test_a_file_that_is_never_free_is_an_error(hold, monkeypatch, read_only):
    for name in ("READ_WAIT", "WRITE_WAIT"):
        monkeypatch.setattr(connection, name, 0.2)
    hold(30)
    with (
        pytest.raises(TimeoutError, match="Another program has .* open"),
        connection.connect(read_only=read_only),
    ):
        pass


def test_a_file_that_is_not_there_is_an_error_at_once(tmp_path, monkeypatch):
    monkeypatch.setenv(nocloud.WAREHOUSE_VARIABLE, str(tmp_path / "no.duckdb"))
    with pytest.raises(IOException), connection.connect(read_only=True):
        pass
