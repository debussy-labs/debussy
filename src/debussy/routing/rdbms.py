"""The relational databases: which provider describes each one.

A database is a source of the RDBMS ingestion and, when it can upsert, a destination of
the reverse ETL and of synthetic data. A new one is all of them (``CODING_STANDARDS.md``). The engines and the orchestrators name none: they ask this module for
the entry of the type a connection or a pipeline gives (``find``), and read what they
need from it. Each provider package declares its databases in ``RDBMS``: database
name -> ``"module"``. That module is the entry, with these names:

* ``ALIASES``: the other names of the database.
* ``PORT``: the port its servers listen on when nothing changes it, which a new connection
  proposes. A database that is a file has none.
* ``JDBC``: the class of its JDBC driver and the URL the Spark jobs fill
  (``debussy.engine.spark.jdbc``), and ``JDBC_ARTIFACT``, the Maven ``group:artifact`` of
  the driver.
* ``READ_ONLY_SESSION``: the SQL that makes a session read-only, sent before the
  extraction query; ``None`` when the database has none.
* ``column_type(column)``: the database's type of an ISO SQL ``column``, as the
  warehouses' (``debussy.routing.warehouse``), and ``iso_type(column)``: the ISO SQL type
  of a ``NativeColumn`` (``debussy.core.contracts.types``). They are written apart, since
  neither can be derived from the other. Both raise ``ValueError`` when there is no type
  that holds every value, except that ``column_type`` drops the fractional seconds the
  database cannot hold, with a warning (``fit_seconds``, in the same module).
* ``tables(connection, schema=None)``: the names of the tables of ``schema``, else of the
  default one.
* ``describe(connection, query)``: the columns of the result of ``query``, which reads no
  row, as ``NativeColumn`` objects for ``iso_type``. A column that may be null is
  ``nullable``.
* ``quote(connection, name)``: ``name`` as an identifier in a query, quoted if needed.

``connection`` is SQLAlchemy's, with a read-only session, else the one ``open_source``
returns. ``debussy new pipeline`` and ``debussy schema`` read the source with them.

How the database is reached, one of:

* ``DRIVER``: the SQLAlchemy driver of the connections that name none.
* ``read_query(settings, database, query)``: a reader of its own, which returns a
  DataFrame, for a database read without SQLAlchemy. It chooses among the database's
  drivers (``debussy.connections.drivers``). It comes with ``open_source(settings,
  database)``: a DB-API connection with a read-only session.

And, only for the databases they apply to:

* ``table_comment(connection, table)``: the comment of ``table`` as named in a query,
  or ``None`` if it has none. Optional for databases without table comments.
* ``LIMIT_ROWS``: the SQL that makes the session return ``{limit}`` rows at most, for a
  database whose driver reads every row of a query (``Source.read``).
* ``SUPPORTS_FROM_ONLY``: ``True`` when ``ONLY`` can precede a table name in a
  ``FROM`` clause. Otherwise the query reader treats it as a name.
* ``exact_times(execute, query, columns)``: the SQL that reads ``query`` with the times
  finer than microseconds in ``columns`` as text, for a database whose Python driver drops
  those digits. ``execute`` runs a SQL text and returns its rows.
* ``upsert_statement(table, columns, source=None)``: the statement that writes
  ``columns`` into ``table`` and updates the rows whose primary key exists: bound
  parameters, or the rows of the table ``source``. Without it, the database is not a
  destination. ``upsert_parameters(columns, rows)`` turns the rows into the statement's
  parameters when they are not named after the columns.
* ``IS_FILE``: ``True`` when the database is a file, whose connection has a ``path`` and
  no host.
* ``TIMESTAMP_LITERAL``: how a query writes a time, with ``{value}`` in place of its text,
  for a database that does not compare a time with a plain text.
* ``attach_schema(engine, schema)``: makes ``schema`` exist on the connections of a
  SQLAlchemy ``engine``, for a database without schemas.

What only Airflow has for a database, such as the type of its connections, is in
``debussy.orchestrator.airflow.integrations``.

To add a database, for example Oracle:

1. Write its entry in ``src/debussy/provider/database/oracle/``.
2. Declare ``RDBMS = {"oracle": "debussy.provider.database.oracle.dialect"}`` in the
   package's ``__init__.py``. In ``pyproject.toml``, add the package to the entry points
   ``debussy.providers``, and an extra with its driver.
3. For Airflow, add its connections to ``integrations/rdbms.py``. A database with a
   ``read_query`` does not need it: it is read as in a local run.

A product that is both a database and a warehouse declares both in its package.

Only relational databases are here: an entry has SQL, JDBC and column types. A document
store, such as MongoDB, needs a declaration and a router of its own.
"""

from importlib import import_module
from types import ModuleType

from debussy.registry.providers import declared


def registered() -> dict[str, str]:
    """Database name -> the module that describes it."""
    return declared("RDBMS")


def names() -> dict[str, str]:
    """Every name of the databases, aliases included -> the database's own name.

    A name that two databases have is an error.
    """
    databases = registered()
    found = {name: name for name in databases}
    for name, module in databases.items():
        for alias in import_module(module).ALIASES:
            if alias in found:
                raise ValueError(
                    f"The databases {found[alias]!r} and {name!r} are both named "
                    f"{alias!r}"
                )
            found[alias] = name
    return found


def find(name: str) -> ModuleType | None:
    """The entry of the database ``name``, or ``None`` when no provider has it."""
    found = names().get(name.lower())
    return import_module(registered()[found]) if found else None


def destinations() -> dict[str, str]:
    """The ``names`` of the databases Debussy can write to."""
    return {
        name: database
        for name, database in names().items()
        if hasattr(find(database), "upsert_statement")
    }


def destination(name: str) -> ModuleType:
    """The entry of the database ``name``, one of the ``destinations``."""
    entry = find(name)
    if entry is None or not hasattr(entry, "upsert_statement"):
        databases = ", ".join(sorted(destinations()))
        raise ValueError(f"{name!r} is not a database to write to: {databases}")
    return entry
