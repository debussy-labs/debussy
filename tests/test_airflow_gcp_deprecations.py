"""The BigQuery operators run without the provider deprecation warnings that
do not apply to Debussy, and only those."""

import warnings

import pytest

pytest.importorskip("airflow.providers.google")

from airflow.providers.google.cloud.operators import bigquery  # noqa: E402

from debussy.provider.gcp import airflow as gcp_airflow  # noqa: E402


@pytest.mark.parametrize(
    "name", ["BigQueryCreateTableOperator", "BigQueryUpdateTableOperator"]
)
def test_only_the_unused_deprecations_are_ignored(name, monkeypatch):
    def execute(self, context):
        warnings.warn(
            "The default value of `use_legacy_sql` is deprecated and will change",
            DeprecationWarning,
            stacklevel=1,
        )
        warnings.warn(
            "BigQueryInsertJobOperator's `job_id_path` XCom is deprecated",
            DeprecationWarning,
            stacklevel=1,
        )
        warnings.warn("something else", DeprecationWarning, stacklevel=1)
        return "done"

    monkeypatch.setattr(getattr(bigquery, name), "execute", execute)
    operator = getattr(gcp_airflow, name)(
        task_id="t", table_resource={}, dataset_id="d", table_id="t"
    )
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert operator.execute({}) == "done"
    assert [str(warning.message) for warning in caught] == ["something else"]
