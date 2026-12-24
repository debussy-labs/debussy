"""MySQL and MariaDB."""

#: The databases this provider describes (``debussy.routing.rdbms``).
RDBMS = {"mysql": "debussy.provider.database.mysql.dialect"}

#: Top-level module -> the extra that installs it (``debussy.registry.providers.missing_extra``).
EXTRAS = {"pymysql": "mysql"}
