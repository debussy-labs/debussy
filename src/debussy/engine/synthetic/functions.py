"""Values made by Python functions of the pipeline's author.

The YAML names a function, such as ``shop.values:tax_id``. For each row it is called with a
``random.Random`` seeded for the row, the row's columns declared before its own, and the
``params`` of the YAML as keyword arguments. It has to draw from that generator only, so
that running the pipeline again gives the same data.
"""

import importlib
import random
from collections.abc import Callable

from debussy.engine.synthetic import convert, draws
from debussy.engine.synthetic.columns import Column


def load(function: str, where: str) -> Callable:
    """The function that ``function``, ``module:name``, stands for."""
    module_name, name = function.split(":")
    try:
        module = importlib.import_module(module_name)
    except ImportError as error:
        raise ValueError(
            f"{where}: cannot import {module_name}, of the function {function}: {error}. "
            "It must be importable where the task runs: in an installed package or in "
            "the DAGs folder (--root in debussy run)"
        ) from error
    found = getattr(module, name, None)
    if not callable(found):
        raise ValueError(f"{where}: {module_name} has no function {name}")
    return found


def values(
    column: Column,
    stream: draws.Stream,
    rows,
    turns,
    earlier: dict[str, list],
    where: str,
) -> list:
    """The values of ``column`` for ``rows``, whose columns so far are ``earlier``."""
    function = load(column.options["function"], where)
    params = column.options["params"]
    found = []
    for position, seed in enumerate(stream.bits(rows, turns).tolist()):
        # Not for secrets: the same row always has the same numbers.
        generator = random.Random(seed)  # noqa: S311
        row = {name: values[position] for name, values in earlier.items()}
        try:
            value = function(generator, row, **params)
        except Exception as error:
            raise ValueError(
                f"{where}: the function {column.options['function']} failed on row "
                f"{rows[position]}: {type(error).__name__}: {error}"
            ) from error
        try:
            found.append(convert.checked(value, column.type))
        except ValueError as error:
            raise ValueError(
                f"{where}: the function {column.options['function']}: {error}"
            ) from None
    return found
