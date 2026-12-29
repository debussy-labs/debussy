"""The synthetic data engine: the rows of a ``synthetic_to_rdbms`` pipeline.

It runs in the task's process, as pandas does, and has no settings in the environment. A
value depends only on the seed, its table, its column and the number of its row (and of
the update that changed it), never on the rows already written or on the run that writes
them. So a rerun writes the same rows, and nothing is read from the database or passed
between tasks.

* ``definitions`` reads and checks the tables a pipeline declares (``reading`` has the
  checks of each value).
* ``draws`` has the random numbers, and ``timeline`` the rows a table has over time.
* ``values`` makes the columns, with ``fakes`` for the realistic ones and ``convert``
  for the types; ``changes`` picks the rows a run updates or deletes.
* ``ddl`` creates the tables, and ``run`` has the ``synthetic.*`` actions.
"""
