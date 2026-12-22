"""The ``pipeline:`` section of a composition.

It holds its id, schedule and run settings, in keys every orchestrator understands, plus
each orchestrator's own settings under its name (``pipeline.airflow:``).

The neutral keys and what each orchestrator makes of them:

==================  ==================  =====================  ======================
Key                 Airflow             Prefect                Dagster
==================  ==================  =====================  ======================
``id``              ``dag_id``          deployment name        job name
``description``     ``description``     ``description``        ``description``
``tags``            ``tags``            ``tags``               ``tags`` (``k:v``)
``schedule``        ``schedule``        ``Cron`` schedule      ``cron_schedule``
``timezone``        dates' time zone    schedule ``timezone``  ``execution_timezone``
``start_date``,     same                windows computed by    partitions'
``end_date``                            Debussy                ``start_date``/``end_date``
``max_active_runs`` same                ``concurrency_limit``  run queue tag limits
``retries``,        ``default_args``    task ``retries``,      ``RetryPolicy``
``retry_delay``                         ``retry_delay_seconds``
==================  ==================  =====================  ======================

Only Airflow exists today; the other columns say why each key is neutral.

``split_by_movement: true`` builds one workflow per movement instead of one for
the whole pipeline (one DAG per movement on Airflow, one plan per movement
locally), each with the id ``<id>.<movement name>``. Each movement then runs,
fails and is rerun on its own. Every workflow gets the same settings.
Anything else goes under the orchestrator's name, such as
``pipeline.airflow.catchup`` or ``pipeline.airflow.default_args``.

The old section ``dag_parameters:`` (with ``dag_id``) still loads, with a
``DebussyDeprecationWarning``, until Debussy 3.0: its keys pass to the
Airflow DAG as before.
"""

import datetime as dt
from dataclasses import dataclass, field
from typing import Any

from debussy.core.deprecation import deprecated

#: The orchestrator-neutral keys of ``pipeline:``.
NEUTRAL_KEYS = (
    "id",
    "description",
    "tags",
    "schedule",
    "timezone",
    "start_date",
    "end_date",
    "max_active_runs",
    "retries",
    "retry_delay",
)
#: Keys that shape how the pipeline is built, not passed to the orchestrator.
LAYOUT_KEYS = ("split_by_movement",)
#: The keys of ``dag_parameters:`` that have a neutral key (``dag_id`` is
#: ``id``); the others become the Airflow settings.
_DAG_PARAMETERS_NEUTRAL = (
    "description",
    "tags",
    "schedule",
    "start_date",
    "end_date",
    "max_active_runs",
)


def orchestrator_names() -> tuple[str, ...]:
    """The orchestrators that can have settings under ``pipeline:``.

    See ``debussy.orchestrator.ORCHESTRATORS``.
    """
    from debussy.registry.orchestrators import ORCHESTRATORS

    return ORCHESTRATORS


def _datetime(value, key: str) -> dt.datetime | None:
    if value is None or isinstance(value, dt.datetime):
        return value
    if isinstance(value, dict):
        return dt.datetime(**value)
    if isinstance(value, dt.date):
        return dt.datetime(value.year, value.month, value.day)
    if isinstance(value, str):
        return dt.datetime.fromisoformat(value)
    raise TypeError(f"pipeline.{key}: invalid type {type(value).__name__}")


@dataclass(frozen=True)
class ConfigPipeline:
    """The ``pipeline:`` section.

    ``orchestrators`` holds each orchestrator's own settings by name (``{"airflow": {...}}``).
    """

    id: str
    description: str | None = None
    tags: tuple[str, ...] = ()
    schedule: str | None = None
    #: The time zone of ``schedule``, ``start_date`` and ``end_date``
    #: (an IANA name such as ``America/Sao_Paulo``). Default: UTC.
    timezone: str | None = None
    start_date: dt.datetime | None = None
    end_date: dt.datetime | None = None
    max_active_runs: int | None = None
    #: Default attempts after a failed task, and seconds between them.
    retries: int | None = None
    retry_delay: float | None = None
    #: Build one workflow per movement (``<id>.<movement name>``) instead of one.
    split_by_movement: bool = False
    orchestrators: dict[str, dict[str, Any]] = field(default_factory=dict)

    def __post_init__(self):
        if not self.id or not isinstance(self.id, str):
            raise ValueError("pipeline.id is required: the pipeline's name")
        object.__setattr__(self, "tags", tuple(self.tags or ()))
        object.__setattr__(self, "start_date", _datetime(self.start_date, "start_date"))
        object.__setattr__(self, "end_date", _datetime(self.end_date, "end_date"))
        if not isinstance(self.split_by_movement, bool):
            raise TypeError("pipeline.split_by_movement must be true or false")
        if isinstance(self.retry_delay, dt.timedelta):
            object.__setattr__(self, "retry_delay", self.retry_delay.total_seconds())

    def options(self, orchestrator: str) -> dict[str, Any]:
        """The settings of one orchestrator, such as ``pipeline.airflow``."""
        return dict(self.orchestrators.get(orchestrator) or {})

    def neutral(self) -> dict[str, Any]:
        """The neutral keys that are set, by name."""
        values = {key: getattr(self, key) for key in NEUTRAL_KEYS}
        values["tags"] = list(self.tags) or None
        return {key: value for key, value in values.items() if value is not None}

    @classmethod
    def from_dict(cls, data: dict, source: str = "") -> "ConfigPipeline":
        """A ``pipeline:`` section as written in YAML."""
        where = f" in {source}" if source else ""
        if not isinstance(data, dict):
            raise TypeError(f"pipeline{where} must be a mapping")
        names = orchestrator_names()
        values, orchestrators = {}, {}
        for key, value in data.items():
            if key in NEUTRAL_KEYS or key in LAYOUT_KEYS:
                values[key] = value
            elif key in names:
                if not isinstance(value, dict):
                    raise TypeError(f"pipeline.{key}{where} must be a mapping")
                orchestrators[key] = dict(value)
            else:
                raise ValueError(
                    f"pipeline{where}: unknown key {key!r}. The keys every "
                    f"orchestrator understands are "
                    f"{', '.join(NEUTRAL_KEYS + LAYOUT_KEYS)}; "
                    "settings of one orchestrator go under its name "
                    f"({', '.join(names)}), such as pipeline.airflow.{key}"
                )
        if "id" not in values:
            raise ValueError(f"pipeline{where}: id is required")
        return cls(**values, orchestrators=orchestrators)

    @classmethod
    def from_dag_parameters(cls, data: dict) -> "ConfigPipeline":
        """The old ``dag_parameters:`` section, with ``dag_id``.

        The keys without a neutral name become the Airflow settings, so the DAG gets the
        same arguments as before.
        """
        data = dict(data)
        if "dag_id" not in data:
            raise ValueError("dag_parameters: dag_id is required")
        values = {"id": data.pop("dag_id")}
        for key in _DAG_PARAMETERS_NEUTRAL:
            if key in data:
                values[key] = data.pop(key)
        orchestrators = {"airflow": data} if data else {}
        return cls(**values, orchestrators=orchestrators)


def pipeline_from_config(config: dict, source: str = "") -> ConfigPipeline:
    """Pop ``pipeline`` from a composition's YAML values and return it.

    The deprecated ``dag_parameters`` is read too.
    """
    has_new, has_old = "pipeline" in config, "dag_parameters" in config
    where = f" in {source}" if source else ""
    if has_new and has_old:
        raise ValueError(
            f"Set pipeline only{where}: dag_parameters is its deprecated name"
        )
    if has_new:
        return ConfigPipeline.from_dict(config.pop("pipeline"), source)
    if has_old:
        deprecated(
            f"dag_parameters{where} is deprecated: rename it to pipeline (with id "
            "instead of dag_id, and Airflow-only keys under pipeline.airflow). "
            "`debussy migrate` rewrites the file. The old keys work until 3.0."
        )
        return as_pipeline(config.pop("dag_parameters"))
    raise ValueError(f"The composition{where} has no pipeline section")


def as_pipeline(value) -> ConfigPipeline:
    """A ``ConfigPipeline`` from a pipeline or an old ``dag_parameters`` value.

    The value can be a ``ConfigPipeline``, the old ``ConfigDagParameters`` or a
    ``dag_parameters`` mapping.
    """
    if value is None or isinstance(value, ConfigPipeline):
        return value
    return ConfigPipeline.from_dag_parameters(dict(value))
