"""Independent Text & Document Processor skeleton (PDF, DOCX, HTML, Markdown, TXT)."""

from __future__ import annotations

from typing import Any

from vdl_core.base_processor import BaseProcessor, register_processor
from vdl_core.models import GoldChunkRecord, Modality, SilverDocumentRecord, ValidationReport


@register_processor
class TextProcessor(BaseProcessor):
    """Skeleton stub — scheduled after lightweight structured/semi-structured modules."""

    modality = Modality.TEXT
    version = "0.1.0"

    def validate(self, input_uri: str, config: dict[str, Any] | None = None) -> ValidationReport:
        supported = (".pdf", ".docx", ".txt", ".md", ".html")
        valid = any(input_uri.lower().endswith(ext) for ext in supported)
        return ValidationReport(
            valid=valid,
            modality=self.modality,
            errors=[] if valid else [f"Unsupported text document URI: {input_uri}"],
        )

    def transform(
        self,
        tenant_id: str,
        source_id: str,
        records: list[dict[str, Any]],
        config: dict[str, Any] | None = None,
    ) -> list[SilverDocumentRecord]:
        raise NotImplementedError("TextProcessor.transform will be implemented after Phase 1 structured/semi-structured.")

    def chunk(
        self,
        documents: list[SilverDocumentRecord],
        config: dict[str, Any] | None = None,
    ) -> list[GoldChunkRecord]:
        raise NotImplementedError("TextProcessor.chunk will be implemented after Phase 1 structured/semi-structured.")
