"""The staged credentials actions.

They hand a source's credentials to a job that runs outside the orchestrator (a Spark
job), then remove them.

``credentials.stage``
    Resolve ``connection`` (a secret URI or a connection id) and write it,
    with ``database``, as one file under ``folder_uri``, replacing the files
    of earlier tries. Returns the file's URI. ``storage_conn_id`` writes
    the file and reads the secrets kept in Google Cloud.
``credentials.delete``
    Delete the files under ``folder_uri`` (``storage_conn_id``). Motifs run
    it whatever the job's outcome (``always_run``).

``debussy.provider.connections.staged`` explains where the files go and how
long they live.
"""

STAGE = "credentials.stage"
DELETE = "credentials.delete"

#: Every staged credentials action.
ACTIONS = (STAGE, DELETE)

#: The folder of the staged files, under the staging bucket.
CREDENTIALS_FOLDER = "debussy/credentials"
