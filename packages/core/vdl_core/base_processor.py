"""BaseProcessor contract and isolated plugin registry for multimodal modules."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from vdl_core.models import (
    GoldChunkRecord,
    Modality,
    SilverDocumentRecord,
    ValidationReport,
)


class BaseProcessor(ABC):
    """Every modality package implements this exact contract independently.

    Zero cross-imports between modality processor packages are permitted.
    """

    modality: Modality
    version: str = "0.1.0"

    @abstractmethod
    def validate(self, input_uri: str, config: dict[str, Any] | None = None) -> ValidationReport:
        """Validate source format, schema, or accessibility before processing."""

    @abstractmethod
    def transform(
        self,
        tenant_id: str,
        source_id: str,
        records: list[dict[str, Any]],
        config: dict[str, Any] | None = None,
    ) -> list[SilverDocumentRecord]:
        """Convert raw extracted records into canonical Silver documents."""

    @abstractmethod
    def chunk(
        self,
        documents: list[SilverDocumentRecord],
        config: dict[str, Any] | None = None,
    ) -> list[GoldChunkRecord]:
        """Split Silver documents into deterministic Gold chunks ready for Delta CDF sync."""


_PROCESSOR_REGISTRY: dict[Modality, type[BaseProcessor]] = {}


def register_processor(processor_cls: type[BaseProcessor]) -> type[BaseProcessor]:
    """Register a BaseProcessor subclass by its modality."""
    modality = processor_cls.modality
    if not isinstance(modality, Modality):
        raise TypeError(f"{processor_cls.__name__}.modality must be a Modality enum value")
    _PROCESSOR_REGISTRY[modality] = processor_cls
    return processor_cls


def get_processor(modality: Modality | str) -> BaseProcessor:
    """Instantiate the registered processor for the given modality."""
    key = modality if isinstance(modality, Modality) else Modality(modality)
    if key not in _PROCESSOR_REGISTRY:
        raise KeyError(f"No processor registered for modality '{key.value}'")
    return _PROCESSOR_REGISTRY[key]()


def list_processors() -> dict[str, str]:
    """Return mapping of registered modality names to processor versions."""
    return {m.value: cls.version for m, cls in sorted(_PROCESSOR_REGISTRY.items(), key=lambda x: x[0].value)}
