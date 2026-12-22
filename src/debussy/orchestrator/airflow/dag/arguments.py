"""The arguments of a pipeline's DAG, from its ``pipeline:`` section.

The neutral keys come first, then ``pipeline.airflow`` as is.
"""

import datetime as dt

import pendulum

#: Neutral keys that are DAG arguments of the same name.
SAME_NAME = ("description", "schedule", "start_date", "end_date", "max_active_runs")


def dag_arguments(pipeline) -> dict:
    """``DAG(...)`` arguments of a ``ConfigPipeline`` (``dag_id`` aside).

    ``tags`` become a list, ``timezone`` the time zone of naive
    ``start_date``/``end_date``, and ``retries``/``retry_delay`` go to
    ``default_args``. A key set both as a neutral key and under
    ``pipeline.airflow`` is an error.
    """
    airflow = pipeline.options("airflow")
    arguments = {}
    for key in SAME_NAME:
        value = getattr(pipeline, key)
        if value is not None:
            arguments[key] = value
    if pipeline.tags:
        arguments["tags"] = list(pipeline.tags)
    if pipeline.timezone:
        zone = pendulum.timezone(pipeline.timezone)
        for key in ("start_date", "end_date"):
            value = arguments.get(key)
            if isinstance(value, dt.datetime) and value.tzinfo is None:
                arguments[key] = value.replace(tzinfo=zone)
    clashes = sorted(set(arguments) & set(airflow))
    if clashes:
        raise ValueError(
            f"pipeline {pipeline.id!r}: set {', '.join(clashes)} in pipeline or in "
            "pipeline.airflow, not both"
        )
    default_args = dict(airflow.pop("default_args", None) or {})
    for key, value in (
        ("retries", pipeline.retries),
        ("retry_delay", pipeline.retry_delay),
    ):
        if value is None:
            continue
        if key in default_args:
            raise ValueError(
                f"pipeline {pipeline.id!r}: set {key} in pipeline or in "
                "pipeline.airflow.default_args, not both"
            )
        default_args[key] = (
            dt.timedelta(seconds=value) if key == "retry_delay" else value
        )
    if default_args:
        arguments["default_args"] = default_args
    return {**arguments, **airflow}
