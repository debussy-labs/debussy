"""What the environment resolves for an engine (``ConfigEnvironment.engine``)."""

from dataclasses import dataclass, field


@dataclass(frozen=True)
class EngineSettings:
    """An engine's section with the platform's values filled in.

    Its buckets are URIs (``ConfigEnvironment.engine``).
    """

    runner: str | None
    project: str | None
    region: str | None
    zone: str | None
    connection_id: str | None
    staging_bucket: str | None
    artifact_bucket: str | None
    options: dict = field(default_factory=dict)
