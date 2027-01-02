"""The headers of the facts, such as an order of its items.

A dimension of them has almost as many rows as the fact, and nobody groups by it. In the
fact stay the key, which is a degenerate dimension, and the attributes.
"""

from collections.abc import Iterable, Mapping


def headers(references: Mapping[str, Iterable[str]]) -> dict[str, str]:
    """Each detail -> its header, by what each table refers to.

    The name of a detail begins with the one of its header, as in ``order_item``. A header
    refers to other tables, and only its details refer to it: a customer with a
    ``customer_address``, whom the orders refer to, is a dimension.
    """
    refers_to = {name: set(others) - {name} for name, others in references.items()}

    def is_detail(name: str, of: str) -> bool:
        return name != of and name.startswith(of)

    found = {
        name
        for name, others in refers_to.items()
        if others
        and all(is_detail(o, name) for o, named in refers_to.items() if name in named)
    }
    return {
        name: max(of, key=len)
        for name, others in refers_to.items()
        if (of := [other for other in others & found if is_detail(name, other)])
    }


def with_header(
    columns: Mapping[str, object], header: str, more: Mapping[str, object]
) -> dict[str, object]:
    """``columns`` of a fact, and the ones of its header with its name in theirs."""
    found = dict(columns)
    for name, value in more.items():
        named = name if header in name.lower() else f"{header}_{name}"
        while named in found:
            named = f"{header}_{named}"
        found[named] = value
    return found


def header_note(header: str) -> str:
    """What to know of the attributes of ``header`` in the fact."""
    return (
        f"The columns of the {header} repeat in each of its rows: do not add them up."
    )
