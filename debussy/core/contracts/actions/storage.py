"""The storage actions.

They copy a file between storages, or load one into a database, without naming a
storage.

Actions and their params:

``storage.to_storage``
    Copy the file at ``source_uri`` to ``destination_uri`` and return where it
    went. ``destination_type`` names the kind of destination (a cloud storage
    of the source's provider, ``sftp``, ``local``...),
    ``destination_connection_id`` its connection, and ``storage_conn_id`` the
    connection that reads the source.
``storage.to_rdbms``
    Upsert the files matching ``storage_file_uri`` (a file, or ``*`` in the
    file name for a sharded export; ``file_format`` ``csv`` with
    ``field_delimiter``, or ``parquet``) into ``table_name`` (``<schema>.
    <table>`` or ``<table>``) of the database of ``connection`` (a secret URI
    or a connection id), of type ``rdbms_type``, in batches of ``batch_size``
    rows (an int, or None for the implementation's default), each committed
    on its own. ``storage_conn_id`` reads the files and the secrets kept in
    Google Cloud. Returns the rows written.

Each orchestrator implements them with what it has: the local orchestrator
with ``debussy.routing.storage`` and the pandas engine, the Airflow
orchestrator with the providers' transfer operators where one exists.
"""

TO_STORAGE = "storage.to_storage"
TO_RDBMS = "storage.to_rdbms"

#: Every storage action.
ACTIONS = (TO_STORAGE, TO_RDBMS)
