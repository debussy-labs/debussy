import os

import inject
import pytest

from debussy.core.config.composition import ConfigComposition
from debussy.core.contracts.workflow import PWorkflowService
from debussy.pipeline.reverse_etl.config import ConfigReverseEtl
from tests.resource.workflow_for_testing import WorkflowServiceForTesting


@pytest.fixture(autouse=True)
def _working_folder_variable(monkeypatch):
    """Set ``$PWD``, which an example names and Windows does not set."""
    if "PWD" not in os.environ:
        monkeypatch.setenv("PWD", os.getcwd())


@pytest.fixture(scope="session")
def workflow_service():
    return WorkflowServiceForTesting()


@pytest.fixture(scope="session")
def config_composition_for_testing():
    return ConfigReverseEtl.load_from_file(
        composition_config_file_path="tests/resource/yaml/reverse_etl/composition.yaml",
        env_file_path="tests/resource/yaml/reverse_etl/environment.yaml",
    )


@pytest.fixture(scope="session")
def inject_testing(workflow_service, config_composition_for_testing):
    def inject_fn(binder: inject.Binder):
        binder.bind(PWorkflowService, workflow_service)
        binder.bind(ConfigComposition, config_composition_for_testing)

    inject.clear_and_configure(inject_fn, bind_in_runtime=False)
