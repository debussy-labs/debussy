"""Deprecated names that still work, with a warning, until Debussy 3.0.

``DebussyDeprecationWarning`` is a ``DeprecationWarning``, which Python hides
when library code raises it: the ``debussy`` command shows it, and the
Airflow loader logs it once per pipeline file.
"""

import warnings


class DebussyDeprecationWarning(DeprecationWarning):
    """A deprecated Debussy key or name, removed in 3.0."""


def deprecated(message: str, stacklevel: int = 3) -> None:
    warnings.warn(message, DebussyDeprecationWarning, stacklevel=stacklevel)
