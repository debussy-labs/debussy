"""The JARs Debussy downloads are kept only if they are the release whose
SHA-256 it knows."""

import hashlib
import re
from pathlib import Path

import pytest

from debussy.connections import jars
from debussy.provider.cloud.gcp.dataproc import connector
from debussy.provider.platform.actian import connection as actian

URL = "https://repo.example.com/x/tool-1.0.jar"


@pytest.fixture
def home(tmp_path, monkeypatch):
    monkeypatch.setenv("DEBUSSY__LOCAL__HOME", str(tmp_path))
    return tmp_path / "cache" / "jars"


def download(monkeypatch, content: bytes, calls: list):
    def fake(url, path):
        calls.append(url)
        Path(path).write_bytes(content)

    monkeypatch.setattr(jars.urllib.request, "urlretrieve", fake)


def test_a_matching_download_is_kept_and_not_downloaded_again(home, monkeypatch):
    calls = []
    download(monkeypatch, b"jar", calls)
    digest = hashlib.sha256(b"jar").hexdigest()
    path = jars.cached_jar(URL, digest, "the tool")
    assert path == str(home / "tool-1.0.jar")
    assert Path(path).read_bytes() == b"jar"
    assert not list(home.glob("*.part"))
    assert jars.cached_jar(URL, digest, "the tool") == path
    assert calls == [URL]


def test_a_different_file_is_deleted_and_raises(home, monkeypatch):
    download(monkeypatch, b"tampered", [])
    expected = hashlib.sha256(b"jar").hexdigest()
    with pytest.raises(jars.ChecksumMismatch, match=expected):
        jars.cached_jar(URL, expected, "the tool")
    assert list(home.iterdir()) == []


def test_a_failed_download_leaves_no_partial_file(home, monkeypatch):
    def fail(url, path):
        Path(path).write_bytes(b"half")
        raise OSError("connection reset")

    monkeypatch.setattr(jars.urllib.request, "urlretrieve", fail)
    with pytest.raises(OSError, match="connection reset"):
        jars.cached_jar(URL, "0" * 64, "the tool")
    assert list(home.iterdir()) == []


@pytest.mark.parametrize("digest", [actian.IIJDBC_SHA256, connector.CONNECTOR_SHA256])
def test_the_pinned_hashes_are_sha256_hex(digest):
    assert re.fullmatch(r"[0-9a-f]{64}", digest)


def test_a_jar_the_user_names_is_not_downloaded_or_checked(home, monkeypatch):
    calls = []
    download(monkeypatch, b"x", calls)
    monkeypatch.setenv(connector.CONNECTOR_JAR_VARIABLE, "/own/gcs.jar")
    assert connector.connector_jar() == "/own/gcs.jar"
    assert actian.jdbc_jar({"jar": "/own/iijdbc.jar"}) == "/own/iijdbc.jar"
    assert calls == []
