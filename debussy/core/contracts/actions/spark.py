"""The Spark actions: what motifs ask of a Spark runner, without naming one.

A motif that runs a Spark job describes it with these named actions and
plain params. This module is the contract: the actions and what their params
mean. It names no runner. The providers implement it, each runner its own way
(``debussy.provider.routing.spark`` lists them and explains how to add one), and the
environment picks the runner (``engines.spark.runner``), so the same pipeline
runs on a cluster in one environment and on a laptop in another.

Every action takes:

* ``runner``: the runner that runs it, from the environment.
* ``name``: a name for the job and its runtime, unique to the run (lower
  case letters, digits and ``-``; runners shorten it as they need).
* ``project``, ``region``, ``zone``, ``connection_id``: the Spark engine's
  provider, when it has one.
* ``staging_bucket``: the engine's bucket for temporary files.
* ``options``: the runner's own settings (cluster size, network...), passed
  as they are. Debussy does not read them.

Actions:

``spark.start``
    Start the runtime the job runs on, when the runner has one that lives
    for the job (a cluster). Also takes ``packages`` and ``properties``, which
    some runtimes set when they start. A runner without one declares
    ``runtime: False`` and motifs do not emit this action.
``spark.submit``
    Run a PySpark job and wait for it: ``main_file_uri``, ``py_file_uris``
    (other Python files the job imports), ``args``, ``packages`` (Maven
    coordinates, such as a JDBC driver), ``jar_file_uris`` and
    ``properties`` (Spark settings).
``spark.stop``
    Stop the runtime of ``spark.start``. Motifs run it whatever the job's
    outcome (``always_run``).
"""

START = "spark.start"
SUBMIT = "spark.submit"
STOP = "spark.stop"

#: Every Spark action.
ACTIONS = (START, SUBMIT, STOP)
