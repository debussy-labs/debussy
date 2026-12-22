"""Download the JAR a driver needs, and check it against its SHA-256.

The JARs come from Maven Central over HTTPS, and are loaded into a JVM that
holds the database's or the bucket's credentials. Each release a Debussy
version downloads has its SHA-256 next to its URL, so a changed or corrupted
file is not loaded. A JAR the user names (``DEBUSSY__ACTIAN__JDBC_JAR`` and so
on) is not downloaded and not checked: it is the user's.
"""

import hashlib
import logging
import urllib.request
from pathlib import Path

from debussy.core.local import local_home

log = logging.getLogger(__name__)

CHUNK = 1024 * 1024


class ChecksumMismatch(RuntimeError):
    """The downloaded file is not the release whose hash Debussy knows."""


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        while chunk := file.read(CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def cached_jar(url: str, sha256: str, description: str) -> str:
    """The path of the JAR at ``url`` in the local cache, downloaded on first use.

    The download is kept only if its SHA-256 is ``sha256``; otherwise it is deleted and
    ``ChecksumMismatch`` is raised.
    """
    path = local_home() / "cache" / "jars" / Path(url).name
    if path.exists():
        return str(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    log.info("Downloading %s: %s", description, url)
    partial = path.with_suffix(".part")
    try:
        urllib.request.urlretrieve(url, partial)  # noqa: S310 (https constant)
        found = sha256_of(partial)
        if found != sha256:
            raise ChecksumMismatch(
                f"{url} has SHA-256 {found}, not the expected {sha256}: the file "
                "was not kept. Download the JAR yourself and name it with its "
                "setting (see the docs) if the release changed."
            )
        partial.replace(path)
    finally:
        partial.unlink(missing_ok=True)
    return str(path)
