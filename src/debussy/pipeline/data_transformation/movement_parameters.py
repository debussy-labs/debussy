"""The parameters of the movements of the data transformations."""

import re
from dataclasses import dataclass

from debussy.core.config.composition import MovementParametersBase
from debussy.core.contracts.actions.dbt import check_flags
from debussy.core.contracts.table import TimePartitioning


@dataclass(frozen=True)
class DbtParameters:
    """The parameters of the ``dbt`` command that runs the transformation.

    :param profiles_dir: If set, passed as the `--profiles-dir` argument to the `dbt` command
    :type profiles_dir: str
    :param target: If set, passed as the `--target` argument to the `dbt` command
    :type target: str
    :param dir: The directory to run the CLI in
    :type dir: str
    :param vars: If set, passed as the `--vars` argument to the `dbt` command
    :type vars: dict
    :param full_refresh: If `True`, will fully-refresh incremental models.
    :type full_refresh: bool
    :param models: The deprecated name of `select` (`--models` is deprecated in
        dbt 1.x and gone in dbt v2): merged into the `--select` argument
    :type models: str
    :param warn_error: If `True`, treat warnings as errors.
    :type warn_error: bool
    :param exclude: If set, passed as the `--exclude` argument to the `dbt` command
    :type exclude: str
    :param select: If set, passed as the `--select` argument to the `dbt` command
    :type select: str
    :param dbt_bin: The `dbt` CLI. Defaults to `dbt`, so assumes it's on your `PATH`
    :type dbt_bin: str
    :param verbose: The operator will log verbosely to the Airflow logs
    :type verbose: bool
    :param data: Must be `False`: it was a `dbt test` flag (data tests only)
        that dbt 1.0 removed, and `dbt run` fails with it.
    :type data: bool
    :param schema: Must be `False`: it was a `dbt test` flag (schema tests only)
        that dbt 1.0 removed, and `dbt run` fails with it.
    :type schema: bool
    """

    dir: str
    profiles_dir: str | None = None
    target: str | None = None
    vars: dict | None = None
    models: str | None = None
    exclude: str | None = None
    select: str | None = None
    dbt_bin: str | None = "dbt"
    verbose: bool | None = True
    warn_error: bool | None = False
    full_refresh: bool | None = False
    data: bool | None = False
    schema: bool | None = False

    def __post_init__(self) -> None:
        check_flags(data=self.data, schema=self.schema)


@dataclass(frozen=True)
class DbtMovementParameters(MovementParametersBase):
    dbt_run_parameters: DbtParameters


@dataclass(frozen=True)
class SqlMovementParameters(MovementParametersBase):
    """A table that a ``SELECT`` writes on the warehouse.

    ``destination_table`` is ``<schema>.<table>``, or has the catalog too. A run replaces
    the table, or, with ``partitioning``, the partition of its logical date.
    ``depends_on`` names the movements to run after that the SQL does not show.
    """

    query: str
    destination_table: str
    partitioning: TimePartitioning | None = None
    depends_on: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not re.fullmatch(r"[\w-]+", self.name):
            raise ValueError(
                "Every movement needs a name of letters, digits, _ and -, not "
                f"{self.name!r}"
            )
        where = f"Movement {self.name}"
        if not isinstance(self.query, str) or not self.query.strip():
            raise ValueError(f"{where}: the query is empty")
        depends_on = self.depends_on
        if not isinstance(depends_on, list | tuple) or not all(
            isinstance(name, str) for name in depends_on
        ):
            raise ValueError(f"{where}: depends_on must be a list of movements")
        object.__setattr__(self, "depends_on", tuple(depends_on))
        if self.partitioning is not None and not self.partitioning.field:
            raise ValueError(f"{where}: the partitioning needs a field")
