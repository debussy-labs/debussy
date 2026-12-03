import inject

from debussy.core.config.config_composition import ConfigComposition
from debussy.core.service.workflow.protocol import PWorkflowService


def inject_dependencies(
    workflow_service: PWorkflowService, config_composition: ConfigComposition
) -> None:
    def inject_fn(binder: inject.Binder):
        binder.bind(PWorkflowService, workflow_service)
        binder.bind(ConfigComposition, config_composition)

    inject.configure(inject_fn, bind_in_runtime=False)
