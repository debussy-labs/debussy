"""The TRACER layers of an environment and the keys that hold buckets."""

from dataclasses import dataclass, field


@dataclass(frozen=True)
class TransientLayer:
    """Data as it arrives. Reserved for template pipelines that land files."""

    landing_bucket: str | None = None


@dataclass(frozen=True)
class RawLayer:
    """Data in a uniform format with its load metadata.

    It is the raw vault in storage (full history) and the raw tables in the warehouse.
    """

    raw_vault_bucket: str
    raw_dataset: str


@dataclass(frozen=True)
class CleanLayer:
    """Validated, deduplicated data."""

    trusted_dataset: str


@dataclass(frozen=True)
class EnhancedLayer:
    """Enriched data, business rules applied."""

    refined_dataset: str | None = None


@dataclass(frozen=True)
class ReverseEtlLayer:
    """The outbound layer.

    It holds query results, their snapshots, and the files delivered to other systems.
    """

    reverse_etl_dataset: str
    temp_dataset: str
    reverse_etl_bucket: str


@dataclass(frozen=True)
class Layers:
    raw: RawLayer
    clean: CleanLayer
    reverse_etl: ReverseEtlLayer
    transient: TransientLayer = field(default_factory=TransientLayer)
    enhanced: EnhancedLayer = field(default_factory=EnhancedLayer)


#: The order of the layers, as in TRACER.
LAYER_NAMES = ("transient", "raw", "clean", "enhanced", "reverse_etl")
LAYER_TYPES = {
    "transient": TransientLayer,
    "raw": RawLayer,
    "clean": CleanLayer,
    "enhanced": EnhancedLayer,
    "reverse_etl": ReverseEtlLayer,
}
#: The keys whose value is a bucket (exported as a URI).
BUCKET_KEYS = (
    "landing_bucket",
    "raw_vault_bucket",
    "reverse_etl_bucket",
    "staging_bucket",
    "artifact_bucket",
)
