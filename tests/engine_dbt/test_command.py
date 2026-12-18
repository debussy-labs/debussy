"""The ``dbt run`` command both orchestrators build."""

import pytest

from debussy.engine.dbt.command import command, selection
from debussy.pipeline.data_transformation.movement_parameters import DbtParameters


def test_the_command_with_every_option():
    assert command(
        dbt_bin="/venvs/dbt/bin/dbt",
        profiles_dir="/p",
        target="dev",
        vars={"logical_date": "2022-01-01"},
        select="a",
        exclude="b",
        warn_error=True,
        full_refresh=True,
    ) == [
        "/venvs/dbt/bin/dbt",
        "--warn-error",
        "run",
        "--profiles-dir",
        "/p",
        "--target",
        "dev",
        "--vars",
        '{"logical_date": "2022-01-01"}',
        "--select",
        "a",
        "--exclude",
        "b",
        "--full-refresh",
    ]


def test_the_minimal_command():
    assert command() == ["dbt", "run"]
    assert command(dbt_bin=None) == ["dbt", "run"]


def test_models_is_merged_into_select():
    assert selection(None, None) is None
    assert selection("a", None) == "a"
    assert selection("a", "b c") == "a b c"
    cmd = command(models="a")
    assert "--models" not in cmd
    assert cmd[-2:] == ["--select", "a"]


@pytest.mark.parametrize("flags", [{"data": True}, {"schema": True}])
def test_the_flags_dbt_removed_are_refused(flags):
    with pytest.raises(ValueError, match="dbt 1.0 removed"):
        command(**flags)
    with pytest.raises(ValueError, match="dbt 1.0 removed"):
        DbtParameters(dir=".", **flags)


def test_the_removed_flags_set_to_false_are_accepted():
    assert DbtParameters(dir=".", data=False, schema=False).data is False
