"""Cloud-independent core contracts, models, schemas, and plugin registries."""

from vdl_core.base_processor import (
    BaseProcessor,
    get_processor,
    list_processors,
    register_processor,
)
from vdl_core.contracts import (
    ComputeAdapter,
    LLMEmbedAdapter,
    SecretsAdapter,
    StorageAdapter,
    VectorDBAdapter,
)
from vdl_core.factory import AdapterRegistry
from vdl_core.hashing import (
    compute_chunk_hash,
    compute_chunk_id,
    compute_content_hash,
    compute_doc_id,
)
from vdl_core.models import (
    BronzeAssetRecord,
    CloudProvider,
    GoldChunkRecord,
    JobStatus,
    JobState,
    LLMResponse,
    Message,
    Modality,
    ScoredChunk,
    SilverDocumentRecord,
    SparkJobSpec,
    TenancyTier,
    TenantConfig,
    ValidationReport,
    VectorRecord,
    VectorSyncStateRecord,
)
from vdl_core.telemetry import MeteringEvent

__all__ = [
    "AdapterRegistry",
    "BaseProcessor",
    "BronzeAssetRecord",
    "CloudProvider",
    "ComputeAdapter",
    "GoldChunkRecord",
    "JobState",
    "JobStatus",
    "LLMEmbedAdapter",
    "LLMResponse",
    "Message",
    "MeteringEvent",
    "Modality",
    "ScoredChunk",
    "SecretsAdapter",
    "SilverDocumentRecord",
    "SparkJobSpec",
    "StorageAdapter",
    "TenancyTier",
    "TenantConfig",
    "ValidationReport",
    "VectorDBAdapter",
    "VectorRecord",
    "VectorSyncStateRecord",
    "compute_chunk_hash",
    "compute_chunk_id",
    "compute_content_hash",
    "compute_doc_id",
    "get_processor",
    "list_processors",
    "register_processor",
]
