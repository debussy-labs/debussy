"""Interfaces: how a user reaches the use cases of ``debussy.application``.

Each turns what the user asked into a call, and shows the result in its own way.

* ``cli``: the ``debussy`` command.
* ``gui``: the desktop app, ``debussy-gui``.

None imports another: what two of them need is a use case (ADR-0055).
"""
