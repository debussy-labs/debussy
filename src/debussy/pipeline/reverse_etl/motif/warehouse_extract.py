from debussy.core.contracts.actions import warehouse
from debussy.core.contracts.tasks import TaskSpec
from debussy.core.model.motif import MotifBase


class WarehouseExtractMotif(MotifBase):
    group_tasks = False

    def __init__(
        self,
        field_delimiter: str | None = ",",
        destination_format: str | None = "CSV",
        print_header: bool | None = True,
        compression: str | None = None,
        connection_id=None,
        name=None,
    ):
        super().__init__(name=name)
        self.field_delimiter = field_delimiter
        self.destination_format = destination_format
        self.print_header = print_header
        self.compression = compression
        self.connection_id = connection_id

    def setup(self, source_table_uri: str, destination_uris: list[str] | str):
        self.source_table_uri = source_table_uri
        self.destination_uris = destination_uris
        return self

    def tasks(self):
        if self.source_table_uri is None:
            raise ValueError("source_table_uri cant be none. initialize on setup")
        if self.destination_uris is None:
            raise ValueError("destination_uris cant be none. initialize on setup")
        return [
            TaskSpec(
                name=self.name,
                action=warehouse.EXTRACT,
                params={
                    "table": self.source_table_uri,
                    "destination_uris": self.destination_uris,
                    "format": self.destination_format,
                    "field_delimiter": self.field_delimiter,
                    "print_header": self.print_header,
                    "compression": self.compression,
                    "connection_id": self.connection_id,
                },
                templated={"table", "destination_uris"},
            )
        ]


def extract_motif(output_config, name: str, connection_id) -> WarehouseExtractMotif:
    """The extract job that writes a movement's ``output_config``.

    The output is a ``CsvFile`` or a ``ParquetFile``.
    """
    file_format = output_config.format.upper()
    if file_format == "CSV":
        return WarehouseExtractMotif(
            name=name,
            destination_format="CSV",
            field_delimiter=output_config.field_delimiter,
            print_header=output_config.print_header,
            connection_id=connection_id,
        )
    if file_format == "PARQUET":
        return WarehouseExtractMotif(
            name=name,
            destination_format="PARQUET",
            field_delimiter=None,
            print_header=None,
            compression=output_config.compression.upper(),
            connection_id=connection_id,
        )
    raise ValueError(f"Format {output_config.format!r} cannot be exported")
