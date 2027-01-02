"""A new project, and the pipelines in it.

``project`` writes the folder with its environment file. ``pipeline`` writes a pipeline in
it: an RDBMS ingestion from the tables of the source (``ingestion``), a BigQuery ingestion from tables and
queries (``bigquery_ingestion``), a dbt transformation from its project
(``dbt_transformation``), SQL transformations
from the raw tables of an ingestion or from the user's SQL (``sql_transformation``), a
data vault or a star schema from the keys of the sources (``data_vault``,
``dimensional_model``), a reverse ETL from a template (``reverse_etl``), or synthetic data
from the tables the user names (``synthetic``).

What the request does not say is asked through a ``Dialog``. Nothing is written before
every question has an answer and the source has been read.
"""
