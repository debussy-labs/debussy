"""The orchestrators read what each provider declares, and neither they nor the
shipped pipelines import a provider package."""

import re
from pathlib import Path

import pytest

from debussy import provider

PACKAGE = Path(__file__).resolve().parents[1] / "debussy"
PROVIDER_IMPORT = re.compile(
    r"^\s*(from|import)\s+debussy\.provider\.(gcp|aws|azure|sftp|nocloud)\b",
    re.MULTILINE,
)


@pytest.mark.parametrize("folder", ["orchestrator", "pipeline"])
def test_no_provider_package_is_imported(folder):
    offenders = [
        str(path.relative_to(PACKAGE))
        for path in (PACKAGE / folder).rglob("*.py")
        if PROVIDER_IMPORT.search(path.read_text(encoding="utf-8"))
    ]
    assert offenders == []


def test_the_local_orchestrator_registers_the_declared_actions():
    from debussy.orchestrator.local.actions import actions

    declared = provider.declared("LOCAL_ACTIONS")
    assert "dataproc.create_cluster" in declared
    for name in declared:
        assert actions.resolve(name)


def test_the_airflow_modules_come_from_the_providers():
    assert provider.airflow_modules() == (
        "debussy.provider.gcp.airflow",
        "debussy.provider.aws.airflow",
        "debussy.provider.azure.airflow",
        "debussy.provider.sftp.airflow",
    )
