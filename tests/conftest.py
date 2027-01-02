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


@pytest.fixture(autouse=True)
def _no_connection_of_the_user(monkeypatch, tmp_path_factory):
    """Keep the tests away from what who runs them saved, and from their vault."""
    home = tmp_path_factory.getbasetemp() / "no-config"
    monkeypatch.setenv("DEBUSSY__CONFIG_HOME", str(home))
    monkeypatch.setenv("PYTHON_KEYRING_BACKEND", "keyring.backends.fail.Keyring")


@pytest.fixture
def vault(monkeypatch, tmp_path):
    """A machine with a vault, in memory, and a folder for the user's settings."""
    keyring = pytest.importorskip("keyring")
    from keyring.backend import KeyringBackend

    class Vault(KeyringBackend):
        priority = 5

        def __init__(self):
            super().__init__()
            self.kept = {}

        def get_password(self, service, username):
            return self.kept.get((service, username))

        def set_password(self, service, username, password):
            self.kept[service, username] = password

        def delete_password(self, service, username):
            del self.kept[service, username]

    monkeypatch.setenv("DEBUSSY__CONFIG_HOME", str(tmp_path / "config"))
    vault = Vault()
    monkeypatch.setattr(keyring, "get_keyring", lambda: vault)
    return vault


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
