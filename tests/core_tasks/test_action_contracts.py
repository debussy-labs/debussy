"""The named actions of ``debussy.core.contracts.actions`` and
``debussy.core.lifecycle``: what each orchestrator implements."""

import pytest

from debussy.core import lifecycle
from debussy.core.contracts.actions import (
    credentials,
    dbt,
    rdbms,
    spark,
    storage,
    synthetic,
    warehouse,
)

CONTRACTS = [credentials, dbt, rdbms, spark, storage, synthetic, warehouse]


def test_bad_descriptions_do_not_hide_other_comments(caplog):
    columns = [
        {"name": "id", "description": "private\x00note"},
        {"name": "amount", "description": "US cents"},
    ]
    assert warehouse.descriptions(None, columns) == {"amount": "US cents"}
    assert "invalid" in caplog.text
    assert "private" not in caplog.text


@pytest.mark.parametrize("contract", CONTRACTS, ids=lambda m: m.__name__)
def test_action_names_start_with_the_contract_name(contract):
    prefix = contract.__name__.rpartition(".")[2] + "."
    assert contract.ACTIONS
    assert all(name.startswith(prefix) for name in contract.ACTIONS)


def test_action_names_are_unique():
    names = [name for c in [*CONTRACTS, lifecycle] for name in c.ACTIONS]
    assert len(names) == len(set(names))


def test_the_local_orchestrator_implements_every_action_but_dbt():
    from debussy.orchestrator.local.actions import actions

    expected = {
        name for c in [*CONTRACTS, lifecycle] if c is not dbt for name in c.ACTIONS
    }
    assert expected <= actions.names()
