"""The fallback of a named action whose provider operator cannot be used.

A cloud action (``bigquery.insert_job``, ``dataproc.create_batch``,
``storage.to_storage``...) runs on Airflow with its provider's operator
(``debussy.orchestrator.airflow.integrations.<provider>``). When that operator cannot be imported,
because the provider package is not installed, or when
``DEBUSSY__AIRFLOW__USE_PROVIDER_OPERATORS=false`` forces it, the DAG gets a
``DebussyActionOperator`` instead: it runs the action's local implementation
(the function the local orchestrator registers, from
``debussy.orchestrator.local.actions``) inside the task. The local functions
read the credentials of the task's Airflow connection
(``debussy.provider.cloud.gcp.credentials.connection_credentials``), and need the
cloud's client libraries (``debussy[gcp]``).

The fallback loses what only the provider operators bring: deferrable mode,
job links in the Airflow UI, cancelling the job when the task is killed, and
OpenLineage. The provider operators stay the default.
"""

import logging
import os

from airflow.sdk import BaseOperator

from debussy.registry.providers import missing_extra

log = logging.getLogger(__name__)

#: Set to ``false`` to run every cloud action with ``DebussyActionOperator``,
#: even when the provider operators are installed.
USE_PROVIDER_OPERATORS_VARIABLE = "DEBUSSY__AIRFLOW__USE_PROVIDER_OPERATORS"


def use_provider_operators() -> bool:
    """Whether cloud actions use their provider operators (the default)."""
    value = os.environ.get(USE_PROVIDER_OPERATORS_VARIABLE, "true")
    return value.strip().lower() not in ("false", "0", "no", "off")


class DebussyActionOperator(BaseOperator):
    """Run a named action's local implementation inside the task.

    ``action`` is the action name, and ``action_params`` its params. The
    params named in ``templated`` are rendered by Airflow, the others are
    passed as they are. The return value goes to XCom, as the provider
    operators' does (a job id, a cluster name...).
    """

    template_fields = ("templated_params",)

    def __init__(
        self,
        *,
        action: str,
        action_params: dict,
        templated: frozenset | set = frozenset(),
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.action = action
        self.templated_params = {
            key: value for key, value in action_params.items() if key in templated
        }
        self.fixed_params = {
            key: value for key, value in action_params.items() if key not in templated
        }
        # Fail when the DAG is built, not when the task runs.
        self._implementation()

    def _implementation(self):
        from debussy.orchestrator.local.actions import actions

        return actions.resolve(self.action)

    def execute(self, context):
        params = {**self.fixed_params, **self.templated_params}
        self.log.info("Running %s with its local implementation", self.action)
        try:
            return self._implementation()(**params)
        except ModuleNotFoundError as error:
            message = missing_extra(error)
            if message is None:
                raise
            raise ModuleNotFoundError(message, name=error.name) from error


def fallback_operator(spec, *, dag, task_group, reason: str, **operator_kwargs):
    """A ``DebussyActionOperator`` for ``spec``.

    It comes after a warning that says why (``reason``).
    """
    log.warning(
        "Task %s (%s): %s. Running the action's local implementation with "
        "DebussyActionOperator instead (no deferrable mode, job links, job "
        "cancellation on kill or OpenLineage).",
        spec.name,
        spec.action,
        reason,
    )
    return DebussyActionOperator(
        task_id=spec.name,
        action=spec.action,
        action_params=dict(spec.params),
        templated=frozenset(spec.templated),
        dag=dag,
        task_group=task_group,
        **operator_kwargs,
    )
