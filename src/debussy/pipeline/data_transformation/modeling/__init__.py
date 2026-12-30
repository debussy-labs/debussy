"""Models declared in YAML, whose tables Debussy writes the SQL of (ADR-0054).

A model compiles to the movements of a ``sql_transformation``, one ``SELECT`` for each
table: ``vault`` declares a data vault, ``select`` writes the SQL, and ``config`` loads
the pipelines.
"""
