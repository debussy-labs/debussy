"""Turns orchestrator-neutral ``TaskSpec`` objects into Airflow operators."""

import dataclasses
from collections.abc import Mapping
from typing import Any

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import BaseOperator, TriggerRule, literal

from debussy.core.contracts.tasks import (
    ActionRegistry,
    Capability,
    TaskSpec,
    check_capabilities,
)
from debussy.core.contracts.tasks.doc import task_doc
from debussy.core.contracts.tasks.spec import TASK_RESULT_PATTERN
from debussy.orchestrator.airflow.tasks.actions import actions
from debussy.orchestrator.airflow.tasks.registry import OperatorFactory

#: Airflow supports every capability of the task contract.
AIRFLOW_CAPABILITIES = frozenset(Capability)

# Values Airflow renders when they are in a templated field. Other objects are
# rendered only if they declare template fields themselves, which params do not.
_RENDERED_TYPES = (str, list, tuple, dict, set)


def build_task(
    spec: TaskSpec,
    *,
    dag,
    task_group=None,
    registry: ActionRegistry = actions,
) -> BaseOperator:
    """Build the operator for one spec.

    A callable action becomes a ``PythonOperator`` that calls it with the
    params as keyword arguments. Airflow renders only the templated params:
    the others are passed through ``literal()``. Its return value goes to
    XCom, so later templates can read it with ``ti.xcom_pull``. A named
    action is built by the operator factory registered for it.
    """
    check_capabilities(
        spec.required_capabilities,
        AIRFLOW_CAPABILITIES,
        subject=f"Task {spec.name!r}",
    )
    # What the task does and where it runs, in the task's Docs tab.
    operator_kwargs = {"doc_md": task_doc(spec)}
    if spec.retries is not None:
        operator_kwargs["retries"] = spec.retries
    if spec.always_run:
        operator_kwargs["trigger_rule"] = TriggerRule.ALL_DONE

    if spec.is_named_action:
        factory: OperatorFactory = registry.resolve(spec.action)
        return factory(spec, dag=dag, task_group=task_group, **operator_kwargs)

    return PythonOperator(
        task_id=spec.name,
        python_callable=spec.action,
        op_kwargs={
            key: _param_value(spec, key, value) for key, value in spec.params.items()
        },
        dag=dag,
        task_group=task_group,
        **operator_kwargs,
    )


def resolve_task_results(
    spec: TaskSpec, task_ids: Mapping[str, str], dag_id: str
) -> TaskSpec:
    """``spec`` with each ``result_of(name)`` turned into an XCom pull of that task.

    The ``result_of`` calls are in its templated params.

    ``task_ids`` maps the names of the tasks already built in the motif to
    their Airflow task ids. A reference to any other task raises
    ``ValueError``.
    """
    if not spec.templated:
        return spec

    def replace(match):
        name = match.group(1)
        if name not in task_ids:
            raise ValueError(
                f"Task {spec.name!r} uses the result of {name!r}, which is not"
                " an earlier task of its motif"
            )
        return f"ti.xcom_pull(dag_id='{dag_id}', task_ids='{task_ids[name]}')"

    def resolve(value):
        if isinstance(value, str):
            return TASK_RESULT_PATTERN.sub(replace, value)
        if isinstance(value, (list, tuple)):
            return type(value)(resolve(item) for item in value)
        if isinstance(value, Mapping):
            return {key: resolve(item) for key, item in value.items()}
        return value

    params = {
        key: resolve(value) if key in spec.templated else value
        for key, value in spec.params.items()
    }
    return dataclasses.replace(spec, params=params)


def _param_value(spec: TaskSpec, key: str, value: Any) -> Any:
    if key in spec.templated or not isinstance(value, _RENDERED_TYPES):
        return value
    return literal(value)
