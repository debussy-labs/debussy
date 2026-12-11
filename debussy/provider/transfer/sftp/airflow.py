"""SFTP on Airflow: the hooks of Debussy's own operators for SFTP paths, with
the SFTP provider (``debussy[airflow-sftp]``). The only module of
``debussy.provider.transfer.sftp`` that imports Airflow; see
``debussy.provider.cloud.gcp.airflow`` for why the Airflow side is a module of its
own."""

import os

#: The package with the SFTP provider's hook.
PROVIDER_PACKAGE = "apache-airflow-providers-sftp"


def _hook(conn_id):
    from airflow.providers.sftp.hooks.sftp import SFTPHook

    return SFTPHook(ssh_conn_id=conn_id)


def sftp_download(path: str, local_path: str, conn_id: str | None) -> None:
    """Download the remote ``path`` to ``local_path``."""
    _hook(conn_id).retrieve_file(path, local_path)


def sftp_upload(local_path: str, path: str, conn_id: str | None) -> None:
    """Upload ``local_path`` to the remote ``path``, creating its folder."""
    hook = _hook(conn_id)
    directory = os.path.dirname(path)
    if directory:
        hook.create_directory(directory)
    hook.store_file(path, local_path)


#: Storage type -> its operations with the provider's hook (see
#: ``debussy.orchestrator.airflow.operators.storages``). SFTP paths have no scheme.
STORAGES = {
    "sftp": {
        "schemes": (),
        "download": sftp_download,
        "upload": sftp_upload,
        "provider": PROVIDER_PACKAGE,
    },
}
