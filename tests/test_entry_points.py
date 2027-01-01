"""Packages of another distribution, found through the same entry points as Debussy's."""

import shutil
import sys
from pathlib import Path

import pytest

from debussy.interface import cli
from debussy.registry import entry_points, orchestrators, providers

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
EXAMPLE = EXAMPLES / "data_ingestion" / "sqlite_sakila_ingestion"
ENVIRONMENT = str(EXAMPLES / "environment.yaml")

PROVIDER = """
WAREHOUSES = {"acmedb": "acme_debussy.warehouse"}
STORAGE_SCHEMES = {"acme": "acme"}
EXTRAS = {"acme_sdk": "client", "boto3": "client"}
"""
PIPELINES = """
COMPOSITION_TYPES = {
    "acme_ingestion": (
        "debussy.pipeline.data_ingestion.config.rdbms:ConfigRdbmsDataIngestion",
        "debussy.pipeline.data_ingestion.composition.rdbms_ingestion"
        ":RdbmsIngestionComposition",
    ),
}
"""


@pytest.fixture
def install(tmp_path, monkeypatch):
    """Install a distribution in a folder of the import path: its modules (name ->
    source) and its entry points (group -> name -> module)."""
    monkeypatch.syspath_prepend(str(tmp_path))

    def install(distribution, modules, groups):
        metadata = tmp_path / f"{distribution.replace('-', '_')}-1.0.dist-info"
        metadata.mkdir()
        (metadata / "METADATA").write_text(
            f"Metadata-Version: 2.1\nName: {distribution}\nVersion: 1.0\n"
        )
        (metadata / "entry_points.txt").write_text(
            "".join(
                f"[{group}]\n" + "".join(f"{k} = {v}\n" for k, v in names.items())
                for group, names in groups.items()
            )
        )
        for name, source in modules.items():
            path = tmp_path / (name.replace(".", "/") + ".py")
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(source)
        entry_points.entries.cache_clear()

    yield install
    entry_points.entries.cache_clear()
    for name in [name for name in sys.modules if name.startswith("acme_debussy")]:
        del sys.modules[name]


@pytest.fixture
def acme(install):
    install(
        "acme-debussy",
        {
            "acme_debussy.__init__": "",
            "acme_debussy.provider": PROVIDER,
            "acme_debussy.pipelines": PIPELINES,
        },
        {
            "debussy.providers": {"acme": "acme_debussy.provider"},
            "debussy.pipelines": {"acme": "acme_debussy.pipelines"},
        },
    )


@pytest.mark.usefixtures("acme")
def test_a_provider_of_another_distribution_declares_like_debussys():
    from debussy.core.config.environment import storage_schemes
    from debussy.routing import warehouse

    assert warehouse.registered()["acmedb"] == "acme_debussy.warehouse"
    assert "duckdb" in warehouse.registered()
    assert storage_schemes()["acme"] == "acme"


@pytest.mark.usefixtures("acme")
def test_a_pipeline_type_of_another_distribution_validates(tmp_path):
    folder = shutil.copytree(EXAMPLE, tmp_path / "pipeline")
    pipeline = folder / "composition.yaml"
    text = pipeline.read_text(encoding="utf-8")
    pipeline.write_text(
        text.replace("composition_type: rdbms_", "composition_type: acme_")
    )
    assert "acme_ingestion" in pipeline.read_text()

    assert cli.main(["validate", str(pipeline), "--env", ENVIRONMENT]) == cli.EXIT_OK


@pytest.mark.usefixtures("acme")
def test_a_missing_library_names_the_extra_of_the_providers_distribution():
    assert providers.missing_extra(ModuleNotFoundError("x", name="acme_sdk")) == (
        "No module named 'acme_sdk': pip install \"acme-debussy[client]\""
    )
    # A library Debussy also uses.
    message = providers.missing_extra(ModuleNotFoundError("x", name="boto3"))
    assert message.endswith('pip install "debussy[aws]"')


def test_the_first_platform_is_the_default_whatever_the_names_are(install):
    from debussy.core.config.environment import scaffold

    install(
        "aaa-debussy",
        {"acme_debussy.first": 'SCAFFOLD = {"aaa": "acme_debussy.first"}'},
        {"debussy.providers": {"aaa": "acme_debussy.first"}},
    )
    platforms = list(scaffold.provider_scaffolds())
    assert platforms[0] == "gcp"
    assert "aaa" in platforms


def test_two_distributions_cannot_give_the_same_name(install):
    install(
        "acme-debussy",
        {"acme_debussy.provider": PROVIDER},
        {"debussy.providers": {"gcp": "acme_debussy.provider"}},
    )
    with pytest.raises(ValueError, match="Two installed packages name 'gcp'") as error:
        providers.declared("WAREHOUSES")
    assert "acme-debussy" in str(error.value)
    assert "debussy.providers" in str(error.value)


def test_two_packages_cannot_declare_the_same_key(install):
    install(
        "acme-debussy",
        {"acme_debussy.provider": 'WAREHOUSES = {"duckdb": "acme_debussy.warehouse"}'},
        {"debussy.providers": {"acme": "acme_debussy.provider"}},
    )
    with pytest.raises(ValueError, match="both declare 'duckdb' in WAREHOUSES"):
        providers.declared("WAREHOUSES")


def test_a_package_that_cannot_be_imported_names_its_distribution(install, capsys):
    install("acme-debussy", {}, {"debussy.providers": {"acme": "acme_debussy.nosuch"}})
    code = cli.main(["validate", str(EXAMPLE / "composition.yaml")])
    assert code != cli.EXIT_OK
    message = capsys.readouterr()
    assert "acme_debussy.nosuch, which acme-debussy names" in message.err + message.out


def test_no_entry_points_says_to_install_again(monkeypatch, capsys):
    """A clone from before the entry points, not installed again."""
    monkeypatch.setattr(entry_points.metadata, "entry_points", lambda group: ())
    entry_points.entries.cache_clear()
    try:
        with pytest.raises(ImportError, match="install it again"):
            orchestrators.names()
        assert cli.main(["validate", "composition.yaml"]) == cli.EXIT_USAGE
    finally:
        entry_points.entries.cache_clear()
    assert "install it again" in capsys.readouterr().err


def test_an_airflow_integration_of_another_distribution_reads_its_connections(install):
    pytest.importorskip("airflow.sdk")
    from debussy.orchestrator.airflow import connections, storages

    install(
        "acme-debussy",
        {
            "acme_debussy.airflow": (
                "CONNECTIONS = {'acme': lambda conn_id: conn_id}\n"
                "STORAGES = {'acme': {'schemes': ('acme',)}}\n"
            )
        },
        {"debussy.airflow_integrations": {"acme": "acme_debussy.airflow"}},
    )
    assert connections.connection_reader("acme")("lake") == "lake"
    assert storages.storage_type("acme://bucket/file") == "acme"


@pytest.fixture
def tape(install, tmp_path):
    """A provider that copies files to a storage destination of its own, ``tape``."""
    install(
        "acme-debussy",
        {
            "acme_debussy.provider": (
                "STORAGE_DESTINATIONS = {'tape': 'acme_debussy.storage:copy_to'}\n"
            ),
            "acme_debussy.storage": (
                "from debussy.routing.storage import read_file\n"
                "def copy_to(source_uri, destination_uri, connection_id, conn_id):\n"
                "    data = read_file(source_uri, conn_id)\n"
                "    return f'{destination_uri}/{connection_id}: {data.decode()}'\n"
            ),
        },
        {"debussy.providers": {"acme": "acme_debussy.provider"}},
    )
    source = tmp_path / "exported.csv"
    source.write_text("id")
    return str(source)


def _copy_to_tape(source_uri):
    from debussy.pipeline.reverse_etl.motif.storage_to_storage import (
        StorageToStorageMotif,
    )
    from tests.resource.workflow_for_testing import WorkflowServiceForTesting

    motif = StorageToStorageMotif(
        workflow_service=WorkflowServiceForTesting(),
        config=None,
        name="copy",
        destination_type="tape",
        destination_uri="vault",
        destination_connection_id="acme",
    )
    motif.setup(storage_uri_prefix=source_uri)
    (spec,) = motif.tasks()
    return spec


def test_a_reverse_etl_copies_to_a_destination_of_another_distribution(tape):
    from debussy.core.contracts.tasks import Capability
    from debussy.orchestrator.local.actions import actions
    from debussy.routing import storage

    assert storage.destination_types() == (
        *("adls", "azure_blob", "gcs", "local", "s3", "sftp", "tape"),
    )
    spec = _copy_to_tape(tape)
    assert Capability.NATIVE_OPERATOR not in spec.required_capabilities
    assert actions.resolve(spec.action)(**spec.params) == "vault/acme: id"


@pytest.mark.parametrize("scheme", ["", "gs://exports/"])
def test_airflow_copies_to_a_destination_without_an_integration(tape, scheme):
    pytest.importorskip("airflow.providers.google")
    import datetime as dt

    from airflow.sdk import DAG

    from debussy.orchestrator.airflow.tasks.build import build_task

    dag = DAG(dag_id="copy", schedule=None, start_date=dt.datetime(2026, 1, 1))
    task = build_task(_copy_to_tape(f"{scheme}{tape}"), dag=dag)
    assert type(task).__name__ == "DebussyActionOperator"
    assert set(task.templated_params) == {"source_uri", "destination_uri"}
    if not scheme:
        assert task.execute({}) == "vault/acme: id"
