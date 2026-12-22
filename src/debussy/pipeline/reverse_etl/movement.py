from pathlib import Path

from debussy.core.lifecycle import PEndPhrase, PStartPhrase
from debussy.core.model.movement import MovementBase
from debussy.pipeline.reverse_etl.config import ConfigReverseEtl
from debussy.pipeline.reverse_etl.movement_parameters import (
    ReverseEtlMovementParameters,
)


def _sql_file_path(query: str) -> Path | None:
    """The ``.sql`` file ``extraction_query_from_temp`` names, if it names one.

    A value that is one line ending in ``.sql`` is a file when it exists. When
    it does not exist and has no whitespace, it is a mistyped path and raises,
    instead of reaching the warehouse as SQL. Anything else, such as
    ``SELECT * FROM db.sql``, is a query.
    """
    candidate = query.strip()
    if "\n" in candidate or not candidate.lower().endswith(".sql"):
        return None
    path = Path(candidate)
    if path.is_file():
        return path
    if not any(char.isspace() for char in candidate):
        raise FileNotFoundError(
            f"extraction_query_from_temp names the file {candidate!r}, which does "
            "not exist. Use an absolute path, such as "
            "${DEBUSSY__PIPELINE_FOLDER}/extract.sql, or a path relative to the "
            "working directory."
        )
    return None


class ReverseEtlMovement(MovementBase):
    config: ConfigReverseEtl

    def __init__(
        self,
        start_phrase: PStartPhrase,
        data_warehouse_to_reverse_etl_phrase,
        data_warehouse_reverse_etl_to_storage_phrase,
        storage_to_destination_phrase,
        end_phrase: PEndPhrase,
        name=None,
        sharded_export: bool = False,
    ) -> None:
        # Database destinations read the export in batches, so the warehouse
        # may write it as many files (``<stem>-*.<ext>``); a storage
        # destination gets the one file the pipeline names.
        self.sharded_export = sharded_export

        self.start_phrase = start_phrase
        self.data_warehouse_to_reverse_etl_phrase = data_warehouse_to_reverse_etl_phrase
        self.data_warehouse_reverse_etl_to_storage_phrase = (
            data_warehouse_reverse_etl_to_storage_phrase
        )
        self.storage_to_destination_phrase = storage_to_destination_phrase
        self.end_phrase = end_phrase
        phrases = [
            self.start_phrase,
            self.data_warehouse_to_reverse_etl_phrase,
            self.data_warehouse_reverse_etl_to_storage_phrase,
            self.storage_to_destination_phrase,
            self.end_phrase,
        ]
        super().__init__(name=name, phrases=phrases)

    @property
    def reverse_etl_table_uri(self):
        return (
            f"{self.config.environment.catalog}."
            f"{self.config.environment.reverse_etl_dataset}."
            f"{self.config.name}_{self.movement_parameters.name}"
        )

    @property
    def reverse_etl_bucket_uri_prefix(self):
        file_name = self.movement_parameters.output_config.file_name
        if self.sharded_export:
            file_name = sharded_file_name(file_name)
        return (
            f"{self.config.environment.reverse_etl_bucket}/"
            f"{self.config.name}/{self.movement_parameters.name}/"
            f"{file_name}"
        )

    @property
    def datawarehouse_to_reverse_etl_query(self):
        return self.movement_parameters.reverse_etl_query

    @property
    def datawarehouse_reverse_etl_extraction_query(self):
        query = self.movement_parameters.extraction_query_from_temp
        sql_file = _sql_file_path(query)
        if sql_file is not None:
            # The file is read when the pipeline is built, so every orchestrator
            # gets the same text. Only ``{reverse_etl_table_uri}`` is replaced
            # (not ``str.format``), so the file keeps single-brace Jinja such as
            # ``{{ logical_date }}``.
            return sql_file.read_text(encoding="utf-8").replace(
                "{reverse_etl_table_uri}", self.reverse_etl_table_uri
            )
        return query.format(reverse_etl_table_uri=self.reverse_etl_table_uri)

    def setup(self, movement_parameters: ReverseEtlMovementParameters):
        self.movement_parameters = movement_parameters
        self.data_warehouse_to_reverse_etl_phrase.setup(
            reverse_etl_query=self.datawarehouse_to_reverse_etl_query,
            reverse_etl_table_uri=self.reverse_etl_table_uri,
        )
        self.data_warehouse_reverse_etl_to_storage_phrase.setup(
            movement_parameters=self.movement_parameters,
            extraction_query=self.datawarehouse_reverse_etl_extraction_query,
            storage_uri_prefix=self.reverse_etl_bucket_uri_prefix,
        )
        self.storage_to_destination_phrase.setup(
            storage_uri_prefix=self.reverse_etl_bucket_uri_prefix
        )
        return self


def sharded_file_name(file_name: str) -> str:
    """``file_name`` with a ``*`` before its extension.

    The warehouse may then write the export as many files (``data.parquet`` ->
    ``data-*.parquet``). A name that has a ``*`` already is kept.
    """
    if "*" in file_name:
        return file_name
    stem, dot, extension = file_name.rpartition(".")
    if not dot or not stem or "/" in extension or "}" in extension:
        return f"{file_name}-*"
    return f"{stem}-*.{extension}"
