"""Actian: Ingres, Actian X, Vector and the Actian Data Platform, which share
the Ingres protocol, SQL and drivers.

Today an Ingres database is a source of the RDBMS ingestion
(``source.type: ingres``): the pandas engine reads it through
``debussy.provider.platform.actian.connection`` (ODBC or JDBC), and the Spark engine
over JDBC (``debussy.engine.spark.jdbc``).

Two drivers, one per extra, chosen by the connection's ``driver`` key:

* ``odbc`` (the default): ``pyodbc`` (``pip install "debussy[actian]"``)
  and the Actian Client's ODBC driver, installed on the machine.
* ``jdbc``: ``JPype1`` and its DB-API module (``pip install
  "debussy[actian-jdbc]"``) with Java 17 or 21; the driver is the pure-Java
  ``iijdbc`` jar, downloaded once from Maven Central. Nothing else to
  install, so it also runs where the client does not (an Apple Silicon Mac,
  CI).
"""

#: Top-level module -> the extra that installs it (``debussy.provider.missing_extra``).
EXTRAS = {"pyodbc": "actian", "jpype": "actian-jdbc"}
