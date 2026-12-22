"""Deprecated: the ``dag_parameters`` section is now ``pipeline``.

See ``debussy.core.config.pipeline``. ``ConfigDagParameters`` still builds a pipeline's
old DAG arguments until Debussy 3.0.
"""

import datetime as dt


class ConfigDagParameters:
    """The old ``dag_parameters`` mapping (``dag_id`` and the Airflow DAG arguments).

    Pass a ``ConfigPipeline`` instead; a config built with this one converts it, with a
    ``DebussyDeprecationWarning``.
    """

    dag_id: str
    start_date: dt.datetime

    def __init__(self, **kwargs):
        self.__dict__ = kwargs

    @classmethod
    def create_from_dict(cls, dag_parameters_dict):
        for key in ("start_date", "end_date"):
            value = dag_parameters_dict.get(key)
            if isinstance(value, dict):
                dag_parameters_dict[key] = dt.datetime(**value)
        return cls(**dag_parameters_dict)

    def keys(self):
        return self.__dict__.keys()

    def __getitem__(self, key):
        return getattr(self, key)
