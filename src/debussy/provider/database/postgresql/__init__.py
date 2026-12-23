"""PostgreSQL."""

#: The databases this provider describes (``debussy.routing.rdbms``).
RDBMS = {"postgresql": "debussy.provider.database.postgresql.dialect"}

#: Top-level module -> the extra that installs it (``debussy.registry.providers.missing_extra``).
EXTRAS = {"psycopg": "postgresql"}
