"""A table definition: its description, columns and time partitioning.

Pipelines describe them in YAML. The warehouse actions take it as plain params
(``Table.columns()``, ``Table.partitioning_dict()``); each warehouse maps the column
types and keeps what it supports (policy tags on BigQuery). The types are ISO SQL's,
or the ones of the definition's ``type_system`` (``debussy.core.contracts.types``).
"""

from dataclasses import asdict, dataclass
from dataclasses import field as dataclass_field

from yaml_env_var_parser import load as yaml_load

from debussy.core.contracts import types


@dataclass
class PolicyTags:
    names: list[str]


@dataclass
class Column:
    """One column: ``name``, ISO SQL ``type`` and ``mode``.

    ``type`` is given in the names of ``type_system`` and kept as ISO SQL
    (``debussy.core.contracts.types``); an ``ARRAY`` becomes the mode ``REPEATED``, and
    ``ROW(...)`` becomes ``ROW`` with ``fields``. The modes are ``NULLABLE``,
    ``REQUIRED`` and ``REPEATED``. It also has a ``description``, the ``fields`` of a
    ``ROW``, and ``policy_tags`` (used by BigQuery).
    """

    name: str
    description: str | None
    type: str
    mode: str = "NULLABLE"
    fields: list["Column"] | None = None
    policy_tags: PolicyTags | None = dataclass_field(
        default_factory=lambda: PolicyTags([])
    )
    type_system: str | None = None

    def __post_init__(self):
        if self.type_system is None:
            self.type_system = types.default_type_system(f"Column {self.name}")
        self.type, mode, inline = types.resolve(
            self.name, self.type, self.type_system, has_fields=bool(self.fields)
        )
        self.type_system = types.ISO
        self.mode = mode or (self.mode.upper() if self.mode is not None else None)
        if inline:
            self.fields = [
                Column(name=name, description=None, type=text, type_system=types.ISO)
                for name, text in inline
            ]

    @classmethod
    def load_from_internal_table_field_interface_dict(
        cls, field_dict, type_system: str | None = None
    ):
        """Load a column from its YAML definition.

        The keys are ``name``, ``data_type``, ``constraint``, ``description``, ``tags``
        and ``fields``. ``type_system`` is the table definition's.
        """
        fields_key = field_dict.get("fields")
        fields = None
        if fields_key:
            fields = []
            for inner_fields in fields_key:
                column = cls.load_from_internal_table_field_interface_dict(
                    inner_fields, type_system
                )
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
            type_system=type_system,
        )
        return field_schema

    def get_field_schema(self):
        """The column as a dict of the ``columns`` param of the warehouse actions."""
        schema = asdict(self)
        # The action's own ``type_system`` param says it for every column.
        del schema["type_system"]
        if self.fields is not None:
            schema["fields"] = [field.get_field_schema() for field in self.fields]
        return schema


@dataclass
class TimePartitioning:
    """A time partitioning.

    It has a ``type`` (``HOUR``, ``DAY``, ``MONTH`` or ``YEAR``), the partitioning
    ``field`` and ``expiration_ms``.
    """

    type: str
    expiration_ms: str | None = None
    field: str | None = None

    def __post_init__(self):
        type_ = self.type.upper()
        if type_ not in ("DAY", "HOUR", "MONTH", "YEAR"):
            raise ValueError(f"Invalid type: {self.type}")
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
    def load_from_dict(cls, table_dict, source: str = "A table definition"):
        """The columns of a definition, whose ``type_system`` names their types.

        ``source`` names the definition in the warning when it has none.
        """
        type_system = table_dict.get("type_system")
        if type_system is None:
            type_system = types.default_type_system(source)
        fields = []
        for field_dict in table_dict["fields"]:
            field = Column.load_from_internal_table_field_interface_dict(
                field_dict, type_system
            )
            fields.append(field)
        return cls(fields=fields)


@dataclass
class Table:
    schema: TableSchema
    partitioning: TimePartitioning | None
    description: str | None = None

    @classmethod
    def load_from_dict(cls, table_dict, source: str = "A table definition"):
        schema = TableSchema.load_from_dict(table_dict, source)
        partitioning = None
        if partitioning_dict := table_dict.get("partitioning"):
            partitioning = data_partitioning_factory(partitioning_dict)
        return cls(
            schema=schema,
            partitioning=partitioning,
            description=table_dict.get("description"),
        )

    @classmethod
    def load_from_file(cls, file_path: str):
        with open(file_path, encoding="utf-8") as file:
            table_dict = yaml_load(file)
        try:
            return cls.load_from_dict(table_dict, f"The table definition {file_path}")
        except ValueError as error:
            raise ValueError(f"{file_path}: {error}") from error

    def as_dict(self):
        return asdict(self)

    def columns(self) -> list[dict]:
        """The columns, as the ``columns`` param of the warehouse actions.

        Their types are ISO SQL: the actions take them with ``type_system="iso"``. See
        ``debussy.core.contracts.actions.warehouse``.
        """
        return [field.get_field_schema() for field in self.schema.fields]

    def partitioning_dict(self) -> dict | None:
        """The time partitioning as a ``partitioning`` param, or ``None``.

        Its keys are ``type``, ``expiration_ms`` and ``field``; the warehouse actions
        take it.
        """
        return asdict(self.partitioning) if self.partitioning else None
