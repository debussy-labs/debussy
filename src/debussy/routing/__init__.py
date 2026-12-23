"""Which provider implements each contract.

There is one router per contract (``debussy.core.contracts.actions``), reading the
providers' declarations (``debussy.provider``), so they name no provider:

* ``warehouse``: ``warehouse.*`` actions (``WAREHOUSES``).
* ``database``: the relational databases, by type (``DATABASES``).
* ``spark``: ``spark.*`` actions (``SPARK_RUNNERS``, ``SPARK_STORAGE``).
* ``storage``: files by URI scheme, and ``storage.to_storage``
  (``FILE_SYSTEMS``, ``STORAGE_DESTINATIONS``).
* ``resources``: the buckets and schemas of ``debussy env check/create``
  (``BUCKETS``, the warehouses' schema functions).
"""
