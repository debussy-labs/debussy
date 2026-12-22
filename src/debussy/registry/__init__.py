"""What this installation of Debussy has, by name.

One module per kind of package: ``providers``, ``engines``, ``pipelines`` and
``orchestrators``. Each lists its packages as import paths and loads one only when a
declaration of it is read, so this package imports no other package of ``debussy``, and
every other one can import it. It is the bottom of the dependency graph
(``tests/test_dependencies.py``).
"""
