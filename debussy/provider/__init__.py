"""Integrations with where the data and the credentials are: one package per
cloud (``gcp``), plus ``nocloud`` for runs without any. Each needs its extra
(``pip install "debussy[gcp]"``); the code imports the client libraries only
when it uses them.
"""
