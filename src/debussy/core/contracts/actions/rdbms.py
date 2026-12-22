"""The relational database actions.

They extract a query from a database to storage, and move the rows of a staging table
into a table.

``rdbms.to_storage``
    Run ``query`` on ``database`` of the ``source_type`` database that
    ``connection`` (a secret URI or a connection id) reaches, and write the
    result as one ``file_format`` file (``parquet``) under ``output_uri``,
    replacing the files of earlier tries. ``column_types`` casts columns to
    the raw table's types, named in ``type_system`` (``iso``; without it, as in a
    table definition that names none); ``storage_conn_id`` reads the secrets kept in Google
    Cloud and writes the file. Returns the rows and the file written.
``rdbms.merge``
    Move the rows of ``source_table`` (a staging table) into ``table_name``
    (both ``<schema>.<table>`` or ``<table>``) of the database of
    ``connection``, of type ``rdbms_type``, in one transaction, by
    ``table_name``'s primary key (plain inserts without one). A missing
    ``table_name`` is created with ``source_table``'s columns. Returns the
    rows moved.
``rdbms.drop_table``
    Drop ``table_name`` of the database of ``connection``, if it exists.

``storage_conn_id`` is the connection of the platform's storage (the
platform's own ``connection_id``), which also reads the secrets kept in
Google Cloud. The pandas engine
implements ``rdbms.to_storage`` (``debussy.engine.pandas.rdbms``), and the
Spark engine extracts with the ``spark.*`` actions instead. ``rdbms.merge``
and ``rdbms.drop_table`` finish the Spark engine's reverse ETL, which writes
a staging table in parallel (``debussy.engine.pandas.staging`` locally).
"""

TO_STORAGE = "rdbms.to_storage"
MERGE = "rdbms.merge"
DROP_TABLE = "rdbms.drop_table"

#: Every relational database action.
ACTIONS = (TO_STORAGE, MERGE, DROP_TABLE)
