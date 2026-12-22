"""The motif protocols of the reverse ETL pipelines."""

from typing import Protocol

from debussy.core.model.motif import PMotif


class PExecuteQueryMotif(PMotif, Protocol):
    sql_query: str

    def setup(self, sql_query: str):
        pass


class PStorageToRdbmsMotif(PMotif, Protocol):
    """Loads the files the reverse ETL exported into a database table.

    The files are ``storage_uri_prefix``, a pattern with ``*``. It is implemented by
    each load engine: ``StorageToRdbmsQueryMotif`` (pandas, in the task) and
    ``SparkStorageToRdbmsMotif`` (Spark, through a staging table).
    """

    def setup(self, storage_uri_prefix: str):
        pass
