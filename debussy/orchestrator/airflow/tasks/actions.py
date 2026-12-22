"""Operator factories for the named actions motifs use.

The cloud-neutral actions are registered here: Debussy's own operators
(``debussy.noop``, ``debussy.begin``, ``dbt.run``, ``rdbms.to_storage``,
``storage.to_rdbms``, ``credentials.stage``, ``credentials.delete``), the
``warehouse.*`` actions, which run on the configured warehouse
(``warehouse_action``), and the ``spark.*`` actions, which run on the runner
their params name (``spark_action``). The cloud actions come from the Airflow side of each
provider (``CLOUD_ACTION_MODULES``): each module declares
``OPERATOR_ACTIONS`` (action -> ``"module:OperatorClass"``) and ``FACTORIES``
(action -> a function that builds the operator), and they are registered
next to the neutral ones. Grouping by cloud keeps everything about Google
Cloud in ``debussy.provider.cloud.gcp``; this package holds no cloud-specific code.

Operator classes are imported when an action is built, so a provider package
is only needed by pipelines that use it. When a cloud action's provider
operator cannot be imported, or ``DEBUSSY__AIRFLOW__USE_PROVIDER_OPERATORS``
is ``false``, the action gets ``DebussyActionOperator``, which runs its local
implementation (``debussy.orchestrator.airflow.tasks.fallback``).
"""

import logging
from importlib import import_module

from debussy.core import lifecycle
from debussy.core.contracts.actions import credentials, dbt, rdbms, storage
from debussy.core.contracts.actions import spark as spark_actions
from debussy.core.contracts.actions import warehouse as warehouse_actions
from debussy.orchestrator.airflow.tasks.fallback import (
    USE_PROVIDER_OPERATORS_VARIABLE,
    DebussyActionOperator,
    fallback_operator,
    use_provider_operators,
)
from debussy.orchestrator.airflow.tasks.registry import actions
from debussy.provider import airflow_modules

log = logging.getLogger(__name__)

#: Cloud-neutral actions -> "module:OperatorClass". The spec's params are
#: passed to the operator as keyword arguments.
OPERATOR_ACTIONS = {
    lifecycle.NOOP: "airflow.providers.standard.operators.empty:EmptyOperator",
    dbt.RUN: "debussy.orchestrator.airflow.operators.dbt:DebussyDbtRunOperator",
    rdbms.TO_STORAGE: "debussy.orchestrator.airflow.operators.rdbms:RdbmsToStorageOperator",
    storage.TO_RDBMS: "debussy.orchestrator.airflow.operators.rdbms:StorageToRdbmsOperator",
    rdbms.MERGE: "debussy.orchestrator.airflow.operators.staging:MergeTableOperator",
    rdbms.DROP_TABLE: "debussy.orchestrator.airflow.operators.staging:DropTableOperator",
    credentials.STAGE: "debussy.orchestrator.airflow.operators.credentials:StageCredentialsOperator",
    credentials.DELETE: "debussy.orchestrator.airflow.operators.credentials:DeleteCredentialsOperator",
}

#: The modules with each provider's Airflow side (``debussy.provider``).
CLOUD_ACTION_MODULES = airflow_modules()


def _import(path: str):
    module_name, _, attribute = path.partition(":")
    return getattr(import_module(module_name), attribute)


def operator_factory(path: str):
    """A factory that builds the operator at ``path`` ("module:Class").

    The operator is named after the spec, with the spec's params as keyword arguments.
    """

    def build(spec, *, dag, task_group, **operator_kwargs):
        operator_class = _import(path)
        return operator_class(
            task_id=spec.name,
            dag=dag,
            task_group=task_group,
            **spec.params,
            **operator_kwargs,
        )

    build.operator_path = path
    return build


#: The Debussy extra that installs each Airflow provider package.
AIRFLOW_EXTRAS = {
    "apache-airflow-providers-google": "airflow-gcp",
    "apache-airflow-providers-amazon": "airflow-aws",
    "apache-airflow-providers-microsoft-azure": "airflow-azure",
    "apache-airflow-providers-sftp": "airflow-sftp",
    "apache-airflow-providers-mysql": "airflow-mysql",
    "apache-airflow-providers-postgres": "airflow-postgresql",
    "apache-airflow-providers-microsoft-mssql": "airflow-mssql",
}


def _missing_provider(error: ImportError) -> bool:
    name = getattr(error, "name", None) or ""
    return name == "airflow.providers" or name.startswith("airflow.providers.")


def provider_package(module_name: str, default: str) -> str:
    """The package of the provider module ``module_name``.

    For example ``airflow.providers.amazon.aws...`` ->
    ``apache-airflow-providers-amazon``.
    """
    parts = module_name.split(".")[2:]
    if not parts:
        return default
    name = (
        "-".join(parts[:2]) if parts[0] == "microsoft" and len(parts) > 1 else parts[0]
    )
    return f"apache-airflow-providers-{name}"


def with_fallback(factory, default_package: str):
    """``factory``, falling back to ``DebussyActionOperator``.

    The fallback is used when its provider operator cannot be imported or the setting
    forces it.
    """

    def build(spec, *, dag, task_group, **operator_kwargs):
        if not use_provider_operators():
            reason = f"{USE_PROVIDER_OPERATORS_VARIABLE} is false"
        else:
            try:
                return factory(spec, dag=dag, task_group=task_group, **operator_kwargs)
            except ImportError as error:
                if not _missing_provider(error):
                    raise
                package = provider_package(error.name, default_package)
                reason = f"{package} is not installed ({error.name} is missing)"
                if package in AIRFLOW_EXTRAS:
                    reason += f'; pip install "debussy[{AIRFLOW_EXTRAS[package]}]"'

        return fallback_operator(
            spec, dag=dag, task_group=task_group, reason=reason, **operator_kwargs
        )

    build.operator_path = getattr(factory, "operator_path", None)
    return build


for _name, _path in OPERATOR_ACTIONS.items():
    actions.register(_name, operator_factory(_path))

for _module_name in CLOUD_ACTION_MODULES:
    _module = import_module(_module_name)
    for _name, _path in getattr(_module, "OPERATOR_ACTIONS", {}).items():
        actions.register(
            _name, with_fallback(operator_factory(_path), _module.PROVIDER_PACKAGE)
        )
    for _name, _factory in getattr(_module, "FACTORIES", {}).items():
        actions.register(_name, with_fallback(_factory, _module.PROVIDER_PACKAGE))


#: Warehouse -> (operator factory, provider package), from each cloud's
#: ``AIRFLOW_WAREHOUSES``.
AIRFLOW_WAREHOUSES = {
    name: (factory, _module.PROVIDER_PACKAGE)
    for _module in map(import_module, CLOUD_ACTION_MODULES)
    for name, factory in getattr(_module, "AIRFLOW_WAREHOUSES", {}).items()
}


def warehouse_action(spec, *, dag, task_group, **operator_kwargs):
    """A ``warehouse.*`` action on the configured warehouse.

    The action is in ``debussy.core.contracts.actions.warehouse``. It uses its
    provider's operators, or ``DebussyActionOperator`` running its functions in the task
    when it declares none (DuckDB). Without a configured warehouse the DAG fails to
    build.
    """
    from debussy.provider.routing import warehouse as warehouses

    name = warehouses.airflow_warehouse()
    # An unknown warehouse, or a column it has no type for, fails here.
    warehouses.check_columns(name, spec.params)
    if name in AIRFLOW_WAREHOUSES:
        factory, package = AIRFLOW_WAREHOUSES[name]
        return with_fallback(factory, package)(
            spec, dag=dag, task_group=task_group, **operator_kwargs
        )
    log.info("Task %s: the %s warehouse runs in the task", spec.name, name)
    return DebussyActionOperator(
        task_id=spec.name,
        action=spec.action,
        action_params=dict(spec.params),
        templated=frozenset(spec.templated),
        dag=dag,
        task_group=task_group,
        **operator_kwargs,
    )


for _name in warehouse_actions.ACTIONS:
    actions.register(_name, warehouse_action)


#: Spark runner -> action -> (operator factory, provider package), from each
#: cloud's ``AIRFLOW_SPARK_RUNNERS``.
AIRFLOW_SPARK_RUNNERS = {
    runner: {
        action: (factory, _module.PROVIDER_PACKAGE)
        for action, factory in factories.items()
    }
    for _module in map(import_module, CLOUD_ACTION_MODULES)
    for runner, factories in getattr(_module, "AIRFLOW_SPARK_RUNNERS", {}).items()
}


def spark_action(spec, *, dag, task_group, **operator_kwargs):
    """A ``spark.*`` action on the runner its params name.

    The action is in ``debussy.core.contracts.actions.spark``. It uses its provider's
    operators, or ``DebussyActionOperator`` running the runner's function in the task
    when it declares none (the local runner).
    """
    from debussy.provider.routing import spark

    runner = spec.params["runner"]
    spark.declaration(runner)  # an unknown runner fails here
    factories = AIRFLOW_SPARK_RUNNERS.get(runner, {})
    if spec.action in factories:
        factory, package = factories[spec.action]
        return with_fallback(factory, package)(
            spec, dag=dag, task_group=task_group, **operator_kwargs
        )
    log.info("Task %s: the %s Spark runner runs in the task", spec.name, runner)
    return DebussyActionOperator(
        task_id=spec.name,
        action=spec.action,
        action_params=dict(spec.params),
        templated=frozenset(spec.templated),
        dag=dag,
        task_group=task_group,
        **operator_kwargs,
    )


for _name in spark_actions.ACTIONS:
    actions.register(_name, spark_action)


@actions.register(lifecycle.BEGIN)
def begin(spec, *, dag, task_group, **operator_kwargs):
    """The first task of a phase (``StartOperator``), which returns the run's dates.

    Its name must be ``begin_<phase>``.
    """
    from debussy.orchestrator.airflow.operators.lifecycle import StartOperator

    phase = spec.params["phase"]
    if spec.name != f"begin_{phase}":
        raise ValueError(f"Task {spec.name!r}: a debussy.begin task is begin_{phase}")
    return StartOperator(phase=phase, dag=dag, task_group=task_group, **operator_kwargs)
