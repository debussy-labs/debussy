"""Random numbers that depend only on a seed, a name and the number of a row.

A sequential generator would give a row other values when a run starts at another row. Here
each number is a hash (SplitMix64) of the row, so any rows can be drawn, in any order, and
the numbers do not change with the version of NumPy.
"""

import hashlib

import numpy as np

_ROW = np.uint64(0x9E3779B97F4A7C15)
_TURN = np.uint64(0xD6E8FEB86659FD93)
#: The ranks of a Zipf distribution counted one by one; the others are approximated.
_EXACT_RANKS = 100_000


def _mix(bits):
    bits = (bits ^ (bits >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
    bits = (bits ^ (bits >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
    return bits ^ (bits >> np.uint64(31))


def seed_of(seed: int, *names: str) -> int:
    """A 64-bit seed for what ``names`` tell apart, such as a table and a column."""
    text = "\x1f".join([str(seed), *names])
    return int.from_bytes(hashlib.sha256(text.encode()).digest()[:8], "big")


class Stream:
    """One independent random number per row, for what ``names`` tell apart."""

    def __init__(self, seed: int, *names: str):
        self._key = np.array([seed_of(seed, *names)], dtype=np.uint64)

    def uniform(self, rows, turns=0):
        """The numbers of ``rows``, from 0 (included) to 1.

        ``turns`` gives other numbers for the same rows, such as one for each update.
        """
        bits = self.bits(rows, turns)
        return (bits >> np.uint64(11)).astype(np.float64) * 2.0**-53

    def bits(self, rows, turns=0):
        """The numbers of ``rows`` as integers of 64 bits."""
        rows = np.atleast_1d(np.asarray(rows)).astype(np.uint64)
        turns = np.atleast_1d(np.asarray(turns)).astype(np.uint64)
        return _mix(_mix(self._key + rows * _ROW) + turns * _TURN)


def normal(first, second):
    """Standard normal numbers from two uniform ones (Box-Muller)."""
    return np.sqrt(-2 * np.log1p(-first)) * np.cos(2 * np.pi * second)


def pick(uniform, weights):
    """The position each ``uniform`` number falls in, as likely as its weight."""
    total = np.cumsum(np.asarray(weights, dtype=np.float64))
    found = np.searchsorted(total, uniform * total[-1], side="right")
    return np.minimum(found, len(total) - 1)


def poisson(uniform, mean: float):
    """Poisson counts of ``mean``, by the inverse of its distribution."""
    if mean <= 0:
        return np.zeros(len(uniform), dtype=np.int64)
    spread = 12 * np.sqrt(mean) + 30
    first = max(0, int(mean - spread))
    counts = np.arange(first, int(mean + spread) + 1)
    # The logarithm of each probability, up to a constant: the mode is far from
    # overflowing whatever the mean.
    logs = np.cumsum(np.log(mean / np.maximum(counts, 1)))
    return counts[pick(uniform, np.exp(logs - np.max(logs)))]


def zipf(uniform, a: float, most):
    """Ranks from 1 to ``most`` (one number, or one per row), each as likely as ``rank ** -a``.

    Past ``_EXACT_RANKS`` the probabilities are the integral of the same curve.
    """
    most = np.broadcast_to(np.asarray(most, dtype=np.int64), uniform.shape)
    if not len(most):
        return np.zeros(0, dtype=np.int64)
    exact = min(int(most.max()), _EXACT_RANKS)
    total = np.cumsum(np.arange(1, exact + 1, dtype=np.float64) ** -a)
    power, middle = 1 - a, exact + 0.5
    tail = np.where(most > exact, ((most + 0.5) ** power - middle**power) / power, 0.0)
    target = uniform * (total[np.minimum(most, exact) - 1] + tail)
    ranks = np.searchsorted(total, target, side="right") + 1
    beyond = ranks > exact
    if beyond.any():
        rest = (target[beyond] - total[-1]) * power + middle**power
        ranks[beyond] = np.rint(rest ** (1 / power)).astype(np.int64)
    return np.minimum(ranks, most)
