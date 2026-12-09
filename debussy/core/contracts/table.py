"""A table definition: its columns and time partitioning, as pipelines
describe them in YAML. The warehouse actions take it as plain params
(``Table.columns()``, ``Table.partitioning_dict()``); each warehouse maps the
column types and keeps what it supports (policy tags on BigQuery)."""

from dataclasses import asdict, dataclass
from dataclasses import field as dataclass_field

from yaml_env_var_parser import load as yaml_load


@dataclass
class PolicyTags:
    names: list[str]


@dataclass
class Column:
    """One column: ``name``, standard SQL ``type`` (``STRING``, ``INT64``,
    ``RECORD``...), ``mode`` (``NULLABLE``, ``REQUIRED``, ``REPEATED``),
    ``description``, the ``fields`` of a ``RECORD``, and ``policy_tags``
    (used by BigQuery)."""

    name: str
    description: str
    type: str
    mode: str = "NULLABLE"
    fields: list["Column"] | None = None
    policy_tags: PolicyTags | None = dataclass_field(
        default_factory=lambda: PolicyTags([])
    )

    def __post_init__(self):
        # those should be upper case
        self.type = self.type.upper()
        if self.mode is not None:
            self.mode = self.mode.upper()

    @classmethod
    def load_from_internal_table_field_interface_dict(cls, field_dict):
        """
        Load a column from its YAML definition (``name``, ``data_type``,
        ``constraint``, ``description``, ``tags``, ``fields``)
        """
        fields_key = field_dict.get("fields")
        fields = None
        if fields_key:
            fields = []
            for inner_fields in fields_key:
                column = cls.load_from_internal_table_field_interface_dict(inner_fields)
                fields.append(column)
        policy_tags = field_dict.get("tags", [])
        policy_tags_ = PolicyTags(names=policy_tags)
        field_schema = cls(
            name=field_dict["name"],
            description=field_dict.get("description"),
            type=field_dict["data_type"],
            mode=field_dict.get("constraint"),
            fields=fields,
            policy_tags=policy_tags_,
        )
        return field_schema

    def get_field_schema(self):
        schema = asdict(self)
        return schema


@dataclass
class TimePartitioning:
    """A time partitioning: ``type`` (``HOUR``, ``DAY``, ``MONTH`` or
    ``YEAR``), the partitioning ``field`` and ``expiration_ms``."""

    type: str
    expiration_ms: str | None = None
    field: str | None = None

    def __post_init__(self):
        type_ = self.type.upper()
        if type_ not in ("DAY", "HOUR", "MONTH", "YEAR"):
            raise ValueError(f"Invalid type: {type}")
        self.type = type_

    def to_dict(self) -> dict:
        ret = {
            "type": self.type,
            "expirationMs": self.expiration_ms,
            "field": self.field,
        }
        return ret

    @classmethod
    def load_from_internal_partitioning_interface_dict(cls, data_dict):
        del data_dict["type"]
        return cls(type=data_dict["granularity"], field=data_dict["field"])


def data_partitioning_factory(data_partitioning):
    partitioning_type = data_partitioning["type"].lower()
    mapping = {"time": TimePartitioning}
    output_cls = mapping.get(partitioning_type)
    if output_cls is None:
        raise TypeError(f"Format `{partitioning_type}` is not supported")
    return output_cls.load_from_internal_partitioning_interface_dict(data_partitioning)


@dataclass
class TableSchema:
    """The columns of a table."""

    fields: list["Column"]

    def as_dict(self):
        return asdict(self)

    @classmethod
    def load_from_dict(cls, table_dict):
        fields = []
        for field_dict in table_dict["fields"]:
            field = Column.load_from_internal_table_field_interface_dict(field_dict)
            fields.append(field)
        return cls(fields=fields)


@dataclass
class Table:
    schema: TableSchema
    partitioning: TimePartitioning

    @classmethod
    def load_from_dict(cls, table_dict):
        schema = TableSchema.load_from_dict(table_dict)
        partitioning = None
        if partitioning_dict := table_dict.get("partitioning"):
            partitioning = data_partitioning_factory(partitioning_dict)
        return cls(schema=schema, partitioning=partitioning)

    @classmethod
    def load_from_file(cls, file_path: str):
        with open(file_path) as file:
            table_dict = yaml_load(file)
        return cls.load_from_dict(table_dict)

    def as_dict(self):
        return asdict(self)

    def columns(self) -> list[dict]:
        """The columns, as the ``columns`` param of the warehouse actions
        (``debussy.core.contracts.actions.warehouse``)."""
        return [field.get_field_schema() for field in self.schema.fields]

    def partitioning_dict(self) -> dict | None:
        """The time partitioning (``type``, ``expiration_ms``, ``field``), as
        the ``partitioning`` param of the warehouse actions, or ``None``."""
        return asdict(self.partitioning) if self.partitioning else None
