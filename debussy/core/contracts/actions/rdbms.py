"""The relational database actions: extract a query from a database to
storage.

``rdbms.to_storage``
    Run ``query`` on ``database`` of the ``source_type`` database that
    ``connection`` (a secret URI or a connection id) reaches, and write the
    result as one ``file_format`` file (``parquet``) under ``output_uri``,
    replacing the files of earlier tries. ``column_types`` casts columns to
    the raw table's types; ``gcp_conn_id`` reads the secrets kept in Google
    Cloud and writes the file. Returns the rows and the file written.

The pandas engine implements it (``debussy.engine.pandas.rdbms``); the Spark
engine extracts with the ``spark.*`` actions instead.
"""

TO_STORAGE = "rdbms.to_storage"

#: Every relational database action.
ACTIONS = (TO_STORAGE,)
