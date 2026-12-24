"""Microsoft SQL Server."""

#: The databases this provider describes (``debussy.routing.rdbms``).
RDBMS = {"mssql": "debussy.provider.database.mssql.dialect"}

#: Top-level module -> the extra that installs it (``debussy.registry.providers.missing_extra``).
EXTRAS = {"pymssql": "mssql"}
