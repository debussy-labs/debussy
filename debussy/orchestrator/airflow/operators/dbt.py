"""dbt operators for Airflow."""

import json
import os
import signal
import subprocess
from pathlib import Path

from airflow.sdk import BaseHook, BaseOperator
from airflow.sdk.exceptions import AirflowException

from debussy.engine.dbt import profiles
from debussy.engine.dbt.command import command as dbt_command


class DbtRunOperator(BaseOperator):
    """Run ``dbt run`` in a subprocess.

    Replaces the operator from the airflow-dbt package (unmaintained, does not
    run on Airflow 3), keeping its arguments.
    """

    ui_color = "#d6522a"
    template_fields = ("vars",)

    def __init__(
        self,
        profiles_dir=None,
        target=None,
        dir=".",
        vars=None,
        models=None,
        exclude=None,
        select=None,
        dbt_bin="dbt",
        verbose=True,
        warn_error=False,
        full_refresh=False,
        data=False,
        schema=False,
        output_encoding="utf-8",
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.profiles_dir = profiles_dir
        self.target = target
        self.dir = dir
        self.vars = vars
        self.models = models
        self.exclude = exclude
        self.select = select
        self.dbt_bin = dbt_bin
        self.verbose = verbose
        self.warn_error = warn_error
        self.full_refresh = full_refresh
        self.data = data
        self.schema = schema
        self.output_encoding = output_encoding
        self._process = None

    def dbt_command(self, command="run"):
        return dbt_command(
            dbt_bin=self.dbt_bin,
            profiles_dir=self.profiles_dir,
            target=self.target,
            vars=self.vars,
            models=self.models,
            select=self.select,
            exclude=self.exclude,
            warn_error=self.warn_error,
            full_refresh=self.full_refresh,
            data=self.data,
            schema=self.schema,
            subcommand=command,
        )

    def execute(self, context):
        cmd = self.dbt_command()
        if self.verbose:
            self.log.info(" ".join(cmd))
        # The command is built from the operator's own arguments, without a shell.
        self._process = subprocess.Popen(  # noqa: S603
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            cwd=self.dir,
            close_fds=True,
            start_new_session=True,
        )
        for line in iter(self._process.stdout.readline, b""):
            self.log.info(line.decode(self.output_encoding).rstrip())
        self._process.wait()
        self.log.info("Command exited with return code %s", self._process.returncode)
        if self._process.returncode:
            raise AirflowException("dbt command failed")

    def on_kill(self):
        if self._process is not None:
            self.log.info("Sending SIGTERM signal to dbt command")
            os.killpg(os.getpgid(self._process.pid), signal.SIGTERM)


class DebussyDbtRunOperator(DbtRunOperator):
    file_name = Path("profiles.yml")
    # The folder is private to this user (see _private_directory).
    tmp_folder_template = "/tmp/{project_name}_dbt/"  # noqa: S108

    def __init__(
        self,
        project_name,
        connection_id,
        profiles_dir=None,
        target=None,
        **kwargs,
    ):
        self.project_name = project_name
        super().__init__(profiles_dir=profiles_dir, target=target, **kwargs)
        self._profiles_dir = Path(profiles_dir) if profiles_dir else None
        self.connection_id = connection_id
        self.base_path = Path(
            self.tmp_folder_template.format(project_name=self.project_name)
        )

    def shallow_stringfy_dict(self, dict_: dict):
        new_dict = {}
        for key, value in dict_.items():
            new_dict[key] = str(value)
        return new_dict

    def stringfy_context(self, context):
        new_dict = self.shallow_stringfy_dict(context)
        return new_dict

    def fill_bigquery_credentials(self, yaml_content: dict):
        """Put the Google Cloud connection's key in ``service-account-json`` targets.

        A connection with ``keyfile_dict`` gives its key; one with ``key_path``
        runs the target with ``method: service-account`` and that file; one with
        neither runs it with ``method: oauth`` (Application Default Credentials).
        """
        if not self.connection_id:
            return

        for target in profiles.targets(yaml_content):
            if str(target.get("method", "")).lower() != "service-account-json":
                continue
            extra = BaseHook.get_connection(self.connection_id).extra_dejson
            # Google provider 10+ stores the keys without the prefix.
            keyfile_dict = extra.get("keyfile_dict") or extra.get(
                "extra__google_cloud_platform__keyfile_dict"
            )
            key_path = extra.get("key_path") or extra.get(
                "extra__google_cloud_platform__key_path"
            )
            if keyfile_dict:
                target["keyfile_json"] = (
                    json.loads(keyfile_dict)
                    if isinstance(keyfile_dict, str)
                    else keyfile_dict
                )
            elif key_path:
                target.pop("keyfile_json", None)
                target["method"] = "service-account"
                target["keyfile"] = key_path
            else:
                target.pop("keyfile_json", None)
                target["method"] = "oauth"

    def read_profiles_file(self, path: Path):
        return profiles.read(path)

    def _private_directory(self, path: Path) -> None:
        """Create ``path`` so that only this user can open it (``profiles``)."""
        try:
            profiles.private_directory(path)
        except PermissionError as error:
            raise AirflowException(
                f"{error}: remove it, or set tmp_folder_template to another folder"
            ) from error

    def create_profiles_file(self, path: Path, content: dict):
        self._private_directory(path.parent)
        profiles.write_private(path, content)

    def update_profiles(self):
        origin_file_path = self._profiles_dir / self.file_name
        destination_file_path = self.base_path / self.file_name
        content = self.read_profiles_file(origin_file_path)
        self.fill_bigquery_credentials(content)
        self.create_profiles_file(destination_file_path, content)
        self.profiles_dir = str(self.base_path)

    def config_dbt_path_env_vars(self):
        """The precedence order is: CLI flag > env var > dbt_project.yml."""
        log_path = self.base_path / "logs"
        target_path = self.base_path / "target"
        packages_path = self.base_path / "dbt_packages"
        os.environ["DBT_LOG_PATH"] = str(log_path)
        os.environ["DBT_TARGET_PATH"] = str(target_path)
        # FIXME: this env var is not working and there is no doc on dbt on how to set this besides dbt_project.yaml
        # so this is not done automatic and this env var should be read on dbt_project.yaml
        os.environ["DBT_PACKAGES_INSTALL_PATH"] = str(packages_path)

    def execute(self, context):
        if self._profiles_dir:
            self.update_profiles()
        self.config_dbt_path_env_vars()
        new_context = self.stringfy_context(context)
        if self.vars is None:
            self.vars = new_context
        else:
            self.vars.update(new_context)
        try:
            super().execute(context)
        finally:
            if self._profiles_dir:
                # The copy holds credentials: do not leave it behind.
                (self.base_path / self.file_name).unlink(missing_ok=True)
