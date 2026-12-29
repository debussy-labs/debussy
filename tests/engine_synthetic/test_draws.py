"""The random numbers of the synthetic data engine."""

import numpy as np
import pytest

from debussy.engine.synthetic import draws

ROWS = np.arange(1, 100_001)


@pytest.fixture(scope="module")
def uniform():
    return draws.Stream(42, "orders", "total").uniform(ROWS)


def test_a_number_depends_only_on_its_row(uniform):
    stream = draws.Stream(42, "orders", "total")
    some = np.array([7, 99_999, 3])
    assert (stream.uniform(some) == uniform[some - 1]).all()


def test_the_numbers_do_not_change_between_releases():
    # Another value here changes the data of every pipeline that already ran.
    found = draws.Stream(42, "orders", "total").uniform([1, 2, 1_000_000], 3)
    assert found.tolist() == pytest.approx(
        [0.799460151368349, 0.12931654744006083, 0.48965993979124456]
    )


@pytest.mark.parametrize(
    "other",
    [
        draws.Stream(43, "orders", "total"),
        draws.Stream(42, "orders", "status"),
        # The names are not joined into the same text.
        draws.Stream(42, "orderst", "otal"),
    ],
)
def test_the_streams_are_independent(uniform, other):
    assert abs(np.corrcoef(uniform, other.uniform(ROWS))[0, 1]) < 0.02


def test_each_turn_gives_other_numbers(uniform):
    again = draws.Stream(42, "orders", "total").uniform(ROWS, 1)
    assert abs(np.corrcoef(uniform, again)[0, 1]) < 0.02


def test_uniform_numbers(uniform):
    assert uniform.min() >= 0
    assert uniform.max() < 1
    counts = np.histogram(uniform, 10, (0, 1))[0]
    assert abs(counts - 10_000).max() < 500


def test_normal_numbers(uniform):
    second = draws.Stream(42, "orders", "second").uniform(ROWS)
    numbers = draws.normal(uniform, second)
    assert numbers.mean() == pytest.approx(0, abs=0.02)
    assert numbers.std() == pytest.approx(1, abs=0.02)


def test_pick_follows_the_weights(uniform):
    found = np.bincount(draws.pick(uniform, [7, 0, 3])) / len(ROWS)
    assert found.tolist() == pytest.approx([0.7, 0, 0.3], abs=0.01)
    assert draws.pick(np.array([1.0]), [1, 1]).tolist() == [1]


@pytest.mark.parametrize("mean", [0.5, 4, 900])
def test_poisson_counts(uniform, mean):
    counts = draws.poisson(uniform, mean)
    assert counts.mean() == pytest.approx(mean, rel=0.02)
    assert counts.var() == pytest.approx(mean, rel=0.05)


def test_poisson_of_no_rows():
    assert draws.poisson(np.array([0.5, 0.9]), 0).tolist() == [0, 0]


def test_zipf_ranks(uniform):
    ranks = draws.zipf(uniform, 1.5, 3)
    weights = np.arange(1, 4) ** -1.5
    expected = weights / weights.sum()
    assert (np.bincount(ranks)[1:] / len(ROWS)).tolist() == pytest.approx(
        expected.tolist(), abs=0.01
    )


def test_zipf_ranks_past_the_exact_ones(uniform, monkeypatch):
    exact = draws.zipf(uniform, 1.2, 5_000)
    monkeypatch.setattr(draws, "_EXACT_RANKS", 100)
    approximate = draws.zipf(uniform, 1.2, 5_000)
    assert approximate.max() <= 5_000
    assert (abs(exact - approximate) <= 1 + 0.01 * exact).all()


def test_zipf_with_a_limit_per_row():
    ranks = draws.zipf(np.array([0.99, 0.99, 0.0]), 1.1, np.array([1, 50, 50]))
    assert ranks[0] == 1
    assert 1 < ranks[1] <= 50
    assert ranks[2] == 1
    assert draws.zipf(np.zeros(0), 1.1, np.zeros(0)).tolist() == []
