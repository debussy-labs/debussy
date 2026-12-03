from dataclasses import dataclass

from debussy.core.config.movement_parameters.base import MovementParametersBase


@dataclass(frozen=True)
class DbtParameters:
    """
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
    :param models: If set, passed as the `--models` argument to the `dbt` command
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
    :param data: ???
    :type data: bool
    :param schema: ???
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


@dataclass(frozen=True)
class DbtMovementParameters(MovementParametersBase):
    dbt_run_parameters: DbtParameters
