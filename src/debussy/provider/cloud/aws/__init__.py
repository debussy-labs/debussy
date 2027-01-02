"""Amazon Web Services, with boto3 (``pip install "debussy[aws]"``).

* ``credentials``: which credentials and region a connection id uses
  (``DEBUSSY__AWS__<ID>``, else boto3's default chain; on Airflow, the
  ``aws`` connection).
* ``storage``: S3 files and buckets, for every part of Debussy that reads or
  writes storage, and ``debussy env check/create``.
* ``secrets_manager``: the connections kept in Secrets Manager
  (``aws-sm:<name>``).
* ``spark``: S3A for the local Spark runner.
* ``scaffold``: ``debussy init`` with platform ``aws``.
* ``airflow``: the S3 hooks of Debussy's own Airflow operators.

AWS can be the platform (``platform: {type: aws, ...}``; buckets become
``s3://`` URIs) or one of the other ``providers`` (S3 reverse ETL
destinations). Spark jobs run with the ``local`` runner for now; EMR comes
next.
"""

#: Platform type -> the scheme of its storage URIs (``ConfigEnvironment``).
STORAGE_SCHEMES = {"aws": "s3"}

#: Storage URI scheme -> the module with ``bucket_exists`` and
#: ``create_bucket`` (``debussy.routing.resources``).
BUCKETS = {"s3": "debussy.provider.cloud.aws.storage"}

#: Storage URI scheme -> the module that reads and writes its files
#: (``debussy.routing.storage``).
FILE_SYSTEMS = {"s3": "debussy.provider.cloud.aws.storage"}

#: ``storage.to_storage`` destination type -> the function that copies a file
#: there on local runs (``debussy.routing.storage.copy_file``).
STORAGE_DESTINATIONS = {"s3": "debussy.provider.cloud.aws.storage:copy_to"}

#: Platform type -> its part of a new environment file (``debussy init``).
SCAFFOLD = {"aws": "debussy.provider.cloud.aws.scaffold"}

#: Platform type -> the Spark runner used when the environment names none:
#: the local runner until the EMR runners come.
SPARK_DEFAULT_RUNNERS = {"aws": "local"}

#: URI scheme -> the module whose ``local_config(connection_id)`` gives a
#: local Spark job what it needs to read and write that scheme.
SPARK_STORAGE = {"s3": "debussy.provider.cloud.aws.spark"}

#: Secret URI prefix -> the function that reads such a secret
#: (``debussy.connections.secrets``).
SECRET_STORES = {"aws-sm:": "debussy.provider.cloud.aws.secrets_manager:read"}

#: Top-level module -> the extra that installs it (``debussy.registry.providers.missing_extra``).
EXTRAS = {"boto3": "aws", "botocore": "aws"}
