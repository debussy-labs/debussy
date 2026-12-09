"""The staged credentials actions: hand a source's credentials to a job that
runs outside the orchestrator (a Spark job), then remove them.

``credentials.stage``
    Resolve ``connection`` (a secret URI or a connection id) and write it,
    with ``database``, as one file under ``folder_uri``, replacing the files
    of earlier tries. Returns the file's URI. ``gcp_conn_id`` reads the
    secrets kept in Google Cloud; ``storage_conn_id`` writes the file.
``credentials.delete``
    Delete the files under ``folder_uri`` (``storage_conn_id``). Motifs run
    it whatever the job's outcome (``always_run``).

``debussy.provider.staged_credentials`` explains where the files go and how
long they live.
"""

STAGE = "credentials.stage"
DELETE = "credentials.delete"

#: Every staged credentials action.
ACTIONS = (STAGE, DELETE)
