import os
from datetime import UTC, datetime

import jinja2
import pytest

from debussy.core.config.loading import _set_window_variables


@pytest.fixture
def window(monkeypatch):
    for name in ("TEST_WINDOW_START", "TEST_WINDOW_END"):
        monkeypatch.delenv(name, raising=False)
    _set_window_variables("TEST")
    template = jinja2.Template(
        "{{ "
        + os.environ["TEST_WINDOW_START"]
        + " }}|{{ "
        + os.environ["TEST_WINDOW_END"]
        + " }}"
    )
    yield template
    for name in ("TEST_WINDOW_START", "TEST_WINDOW_END"):
        os.environ.pop(name, None)


def test_the_window_is_the_data_interval(window):
    rendered = window.render(
        logical_date=datetime(2006, 2, 16, tzinfo=UTC),
        data_interval_start=datetime(2006, 2, 15, tzinfo=UTC),
        data_interval_end=datetime(2006, 2, 16, tzinfo=UTC),
    )
    assert rendered == "2006-02-15 00:00:00|2006-02-16 00:00:00"


def test_hourly_windows_keep_the_time(window):
    # Truncating to the day gave hourly runs an empty window.
    rendered = window.render(
        data_interval_start=datetime(2006, 2, 15, 10, tzinfo=UTC),
        data_interval_end=datetime(2006, 2, 15, 11, tzinfo=UTC),
    )
    assert rendered == "2006-02-15 10:00:00|2006-02-15 11:00:00"
