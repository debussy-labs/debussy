"""``debussy.registry.providers.missing_extra``: which extra installs a missing module."""

from debussy.registry.providers import missing_extra


def test_a_declared_module_names_its_extra():
    error = ModuleNotFoundError("No module named 'google'", name="google.cloud")
    assert missing_extra(error) == (
        "No module named 'google.cloud': pip install \"debussy[gcp]\""
    )
    assert "debussy[nocloud]" in missing_extra(ModuleNotFoundError("x", name="duckdb"))
    assert "debussy[sftp]" in missing_extra(ModuleNotFoundError("x", name="paramiko"))


def test_other_errors_are_left_alone():
    assert missing_extra(ModuleNotFoundError("x", name="numpyx")) is None
    assert missing_extra(ModuleNotFoundError("x")) is None
    assert missing_extra(ValueError("google")) is None
