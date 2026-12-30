"""The synthetic data actions: what motifs ask of the engine that makes the data.

They write to a relational database. Every action takes:

* ``target_type``, ``connection``, ``database``: where the tables are. ``connection`` is
  a secret URI or a connection id, and ``database`` is the one used when it names none.
* ``movements``: the tables, as mappings with the keys of the pipeline's ``movements``.
* ``storage_conn_id``: the credentials of a secret kept in a cloud, if any.

Actions:

``synthetic.prepare_target``
    Create the tables, with their keys and descriptions, and add the columns that are new
    to the ones that exist. ``reset``: whether to empty them too.
``synthetic.generate``
    Write the rows of the table ``movement`` that were created or changed from
    ``data_interval_start`` to ``data_interval_end``. ``movements`` has that table and the
    ones it references. The values follow from the ``seed``, the ``locale``, and the
    pipeline's ``start_date`` and ``timezone``, so running it again writes the same rows.
"""

PREPARE_TARGET = "synthetic.prepare_target"
GENERATE = "synthetic.generate"

#: Every synthetic data action.
ACTIONS = (PREPARE_TARGET, GENERATE)
