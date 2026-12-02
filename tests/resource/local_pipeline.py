"""A small pipeline that runs locally, for the CLI tests:
``tests/resource/local_pipeline.py:pipeline``."""

from types import SimpleNamespace

import inject

from debussy.core.config.config_composition import ConfigComposition
from debussy.core.service.workflow.protocol import PWorkflowService
from debussy.core.tasks import TaskSpec, result_of


def greet(name):
    return f"hello {name}"


def shout(text, fail):
    if fail == "yes":
        raise RuntimeError("asked to fail")
    return text.upper()


class DemoComposition:
    @inject.params(config=ConfigComposition, workflow_service=PWorkflowService)
    def __init__(self, *, config, workflow_service):
        self.config = config
        self.workflow_service = workflow_service

    def auto_play(self):
        service = self.workflow_service
        plan = service.workflow_dag(self.config.dag_id)
        movement = service.movement_group("Demo", plan)
        phrase = service.phrase_group("Hello", plan, movement)
        service.build_tasks(
            "Greet",
            [
                TaskSpec(
                    name="greet",
                    action=greet,
                    params={"name": "{{ params.name }} {{ ds }}"},
                    templated={"name"},
                ),
                TaskSpec(
                    name="shout",
                    action=shout,
                    params={"text": result_of("greet"), "fail": "{{ params.fail }}"},
                    templated={"text", "fail"},
                ),
            ],
            plan,
            phrase,
        )
        return plan


pipeline = (SimpleNamespace(dag_id="demo"), DemoComposition)
