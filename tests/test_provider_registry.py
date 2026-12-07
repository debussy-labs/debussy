"""The orchestrators read what each provider declares and name no provider."""

import re
from pathlib import Path

from debussy import provider

ORCHESTRATOR = Path(__file__).resolve().parents[1] / "debussy/orchestrator"
PROVIDER_IMPORT = re.compile(
    r"^\s*(from|import)\s+debussy\.provider\.(gcp|aws|azure|sftp|nocloud)\b",
    re.MULTILINE,
)


def test_the_orchestrators_import_no_provider_package():
    offenders = [
        str(path.relative_to(ORCHESTRATOR))
        for path in ORCHESTRATOR.rglob("*.py")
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
