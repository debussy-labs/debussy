"""The motif protocols of the reverse ETL pipelines."""

from typing import Protocol

from debussy.core.model.motif import PMotif


class PExecuteQueryMotif(PMotif, Protocol):
    sql_query: str

    def setup(self, sql_query: str):
        pass
