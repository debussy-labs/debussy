"""Azure Data Lake Storage Gen2 URIs, with no client library.

A bucket value of an ``azure`` platform is ``<container>/<path>``, and the storage
account comes from the platform's ``account`` key.
"""

#: The host of a storage account's Data Lake Storage Gen2 endpoint.
DFS_HOST = "{account}.dfs.core.windows.net"


def bucket_uri(value: str, platform) -> str:
    """The ``abfss://`` URI for the bucket value ``<container>/<path>``.

    The URI is ``abfss://<container>@<account>.dfs.core.windows.net/<path>``
    (``BUCKET_URIS``).
    """
    account = platform.options.get("account") if platform is not None else None
    if not account:
        raise ValueError(
            "An azure platform needs platform.account, the storage account of "
            "its containers"
        )
    container, _, path = value.partition("/")
    uri = f"abfss://{container}@{DFS_HOST.format(account=account)}"
    return f"{uri}/{path}" if path else uri


def split(uri: str) -> tuple[str, str, str]:
    """The account, container and path of an ``abfss://`` URI.

    The URI is ``abfss://<container>@<account>.dfs.core.windows.net/<path>``.
    """
    scheme, separator, rest = uri.partition("://")
    if scheme not in ("abfs", "abfss") or not separator:
        raise ValueError(f"Expected an abfss:// URI, got {uri!r}")
    authority, _, path = rest.partition("/")
    container, at, host = authority.partition("@")
    if not at or not container or not host:
        raise ValueError(
            f"{uri!r} must be abfss://<container>@<account>.dfs.core.windows.net/<path>"
        )
    return host.split(".", 1)[0], container, path
