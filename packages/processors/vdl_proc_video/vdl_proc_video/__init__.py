"""Independent Video & Audio Processor — SKELETON ONLY (deferred to Phase 3).

No ffmpeg, Whisper, or GPU dependencies are installed in Phase 0.
"""

from __future__ import annotations

from typing import Any

from vdl_core.base_processor import BaseProcessor, register_processor
from vdl_core.models import GoldChunkRecord, Modality, SilverDocumentRecord, ValidationReport


@register_processor
class VideoProcessor(BaseProcessor):
    """Skeleton stub for future MP4/MKV audio demux, STT & keyframe segmentation."""

    modality = Modality.VIDEO
    version = "0.1.0"

    def validate(self, input_uri: str, config: dict[str, Any] | None = None) -> ValidationReport:
        raise NotImplementedError("VideoProcessor is a Phase 0 skeleton; implementation deferred to Phase 3.")

    def transform(
        self,
        tenant_id: str,
        source_id: str,
        records: list[dict[str, Any]],
        config: dict[str, Any] | None = None,
    ) -> list[SilverDocumentRecord]:
        raise NotImplementedError("VideoProcessor is a Phase 0 skeleton; implementation deferred to Phase 3.")

    def chunk(
        self,
        documents: list[SilverDocumentRecord],
        config: dict[str, Any] | None = None,
    ) -> list[GoldChunkRecord]:
        raise NotImplementedError("VideoProcessor is a Phase 0 skeleton; implementation deferred to Phase 3.")
