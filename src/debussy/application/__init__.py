"""What Debussy does for a user: the use cases that every interface calls.

An interface (``debussy.interface``) turns what the user asked into a call, and shows
what comes back. Nothing here prints, asks, or knows which interface called it: a use case takes
values and returns data, and an ``ApplicationError`` says why it could not.

The checks return an object with ``ok`` and ``to_dict()``, the JSON that every interface
gives.

A process builds one pipeline at a time (ADR-0031), and loading one sets environment
variables (ADR-0032). An interface that serves several requests at once runs each in a
process of its own.
"""
