"""Debussy pipelines: one DAG per pipeline YAML file (written by
`debussy migrate`, replacing the airflow_easy_setup DAG files)."""

from debussy.orchestrator.airflow import load_dags

load_dags(
    globals(),
    pipelines_dir='examples',
    environment_file='examples/environment.yaml',
)
