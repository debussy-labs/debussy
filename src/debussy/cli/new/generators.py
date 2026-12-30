"""The first generator of a synthetic column, chosen by its name and its type.

A starting point: ``Guess.review`` says what to look at when the name does not tell what the
values are.
"""

from dataclasses import dataclass

from debussy.core.contracts.types import ColumnType
from debussy.engine.synthetic import convert

#: The words of a column's name -> the Faker provider of a text. The first match wins.
_TEXTS = (
    ("email", "email"),
    ("phone", "phone_number"),
    ("mobile", "phone_number"),
    ("company", "company"),
    ("job", "job"),
    ("street", "street_address"),
    ("address", "address"),
    ("city", "city"),
    ("state", "state"),
    ("zip", "postcode"),
    ("postcode", "postcode"),
    ("postal", "postcode"),
    ("country", "country"),
    ("url", "url"),
    ("website", "url"),
    ("username", "user_name"),
    ("uuid", "uuid4"),
    ("description", "sentence"),
    ("comment", "sentence"),
    ("comments", "sentence"),
    ("note", "sentence"),
    ("notes", "sentence"),
)
_NAMES = {
    "first_name": "first_name",
    "last_name": "last_name",
    "surname": "last_name",
    "full_name": "name",
    "user_name": "user_name",
}
#: The tables whose ``name`` is a person's.
_PEOPLE = (
    *("customer", "client", "user", "person", "people", "employee", "contact"),
    *("patient", "student", "teacher", "seller", "member", "driver", "author"),
)
_MONEY = ("total", "subtotal", "price", "amount", "cost", "fee", "salary", "revenue")
_COUNTS = ("quantity", "qty", "count", "items")
#: The longest country code.
_CODE_LENGTH = 3

_VALUES = "{choice: {values: [A, B, C]}}"


@dataclass(frozen=True)
class Guess:
    """A ``generator`` as the YAML has it, and what to ``review`` in it."""

    generator: str
    review: str | None = None


def guess(table: str, name: str, kind: ColumnType) -> Guess:
    """The generator of the column ``name`` of ``table``."""
    words = name.lower().split("_")
    if kind.name in convert.MOMENTS:
        return _moment(name.lower(), words, kind)
    if kind.name in convert.NUMBERS:
        return _number(words, kind)
    if kind.name in convert.TEXTS:
        return _text(table.lower(), name.lower(), words, kind)
    if kind.name == "BOOLEAN":
        return Guess("{choice: {values: [true, false]}}")
    if kind.name == "TIME":
        return Guess("{faker: time_object}")
    if kind.name == "JSON":
        return Guess("{choice: {values: [{key: value}]}}", "its values")
    return Guess(_VALUES, "its values")


def _moment(name: str, words: list[str], kind: ColumnType) -> Guess:
    if name in ("created_at", "updated_at"):
        return Guess(f"{{{name}: {{}}}}")
    if name == "deleted_at":
        return Guess("{constant: null}")
    if {"birth", "birthday", "birthdate"} & set(words):
        return Guess("{faker: {provider: date_of_birth, args: {minimum_age: 18}}}")
    provider = "date_this_year" if kind.name == "DATE" else "date_time_this_year"
    return Guess(f"{{faker: {provider}}}", "it does not follow created_at")


def _number(words: list[str], kind: ColumnType) -> Guess:
    if set(_MONEY) & set(words):
        return Guess("{lognormal: {mean: 3.5, sigma: 0.8}}")
    if set(_COUNTS) & set(words):
        return Guess("{poisson: {lam: 2}, min: 1}")
    if "age" in words:
        return Guess("{uniform: {low: 18, high: 80}}")
    return Guess("{uniform: {low: 1, high: 100}}", "its range")


def _text(table: str, name: str, words: list[str], kind: ColumnType) -> Guess:
    if name in _NAMES:
        return Guess(f"{{faker: {_NAMES[name]}}}")
    if name == "name":
        if any(person in table for person in _PEOPLE):
            return Guess("{faker: name}")
        return Guess("{faker: word}", "its values")
    if "country" in words and kind.length and kind.length <= _CODE_LENGTH:
        return Guess("{faker: country_code}")
    provider = next((found for word, found in _TEXTS if word in words), None)
    if provider:
        return Guess(f"{{faker: {provider}}}")
    return Guess(_VALUES, "its values")
