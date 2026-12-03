"""Processing engines: the code that moves and transforms the data inside a
task, whatever orchestrator runs it and wherever the data is. One package per
engine (pandas, and later polars...). Engines that run on a cluster, such as
Spark on Dataproc, are submitted as jobs by the motifs and need nothing here
but their scripts.
"""
