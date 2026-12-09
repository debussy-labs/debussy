import pytest

from debussy.core.contracts.tasks import (
    Capability,
    UnsupportedCapabilityError,
    check_capabilities,
)


def test_capability_values_are_stable():
    # Orchestrators and configuration refer to capabilities by these strings.
    assert {capability.value for capability in Capability} == {
        "scheduling",
        "retries",
        "templating",
        "native_operator",
        "xcom",
    }
    assert Capability("retries") is Capability.RETRIES
    # A StrEnum: members print as their value.
    assert str(Capability.XCOM) == f"{Capability.XCOM}" == "xcom"


def test_check_passes_when_everything_is_provided():
    check_capabilities(
        {Capability.RETRIES},
        {Capability.RETRIES, Capability.SCHEDULING},
        subject="motif X",
    )
    check_capabilities([], [], subject="motif X")


def test_check_reports_every_missing_capability():
    with pytest.raises(UnsupportedCapabilityError) as error:
        check_capabilities(
            [Capability.XCOM, Capability.SCHEDULING, Capability.RETRIES],
            [Capability.RETRIES],
            subject="WarehouseQueryMotif",
        )
    assert error.value.subject == "WarehouseQueryMotif"
    assert error.value.missing == {Capability.XCOM, Capability.SCHEDULING}
    assert str(error.value) == (
        "WarehouseQueryMotif needs capabilities the orchestrator lacks: scheduling, xcom"
    )
