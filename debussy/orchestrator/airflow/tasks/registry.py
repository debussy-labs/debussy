"""The registry of the Airflow orchestrator's named actions."""

from collections.abc import Callable

from airflow.sdk import BaseOperator

from debussy.core.contracts.tasks import ActionRegistry

#: An operator factory for a named action. It is called with the spec, the DAG
#: and task group to build in, and extra operator arguments (for example
#: ``retries``), and returns the operator. It names the operator ``spec.name``
#: and passes the templated params to templated operator fields.
OperatorFactory = Callable[..., BaseOperator]

#: Named actions of the Airflow orchestrator.
actions: ActionRegistry = ActionRegistry("airflow")
