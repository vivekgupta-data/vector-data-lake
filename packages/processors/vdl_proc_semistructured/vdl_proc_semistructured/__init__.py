"""Independent Semi-Structured Data Processor (JSON, XML, Logs) — Phase 1 priority."""

from __future__ import annotations

import json
from typing import Any

from vdl_core.base_processor import BaseProcessor, register_processor
from vdl_core.hashing import compute_chunk_hash, compute_chunk_id, compute_content_hash, compute_doc_id
from vdl_core.models import GoldChunkRecord, Modality, SilverDocumentRecord, ValidationReport


def _flatten(obj: Any, prefix: str = "") -> list[tuple[str, Any]]:
    items: list[tuple[str, Any]] = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            key = f"{prefix}.{k}" if prefix else str(k)
            items.extend(_flatten(v, key))
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            items.extend(_flatten(v, f"{prefix}[{i}]"))
    else:
        items.append((prefix, obj))
    return items


@register_processor
class SemiStructuredProcessor(BaseProcessor):
    """Lightweight Phase 0/1 scaffold flattening nested JSON/log payloads."""

    modality = Modality.SEMI_STRUCTURED
    version = "0.1.0"

    def validate(self, input_uri: str, config: dict[str, Any] | None = None) -> ValidationReport:
        supported = (".json", ".jsonl", ".ndjson", ".xml", ".log")
        valid = any(input_uri.lower().endswith(ext) for ext in supported)
        return ValidationReport(
            valid=valid,
            modality=self.modality,
            errors=[] if valid else [f"Unsupported semi-structured input URI: {input_uri}"],
        )

    def transform(
        self,
        tenant_id: str,
        source_id: str,
        records: list[dict[str, Any]],
        config: dict[str, Any] | None = None,
    ) -> list[SilverDocumentRecord]:
        id_field = (config or {}).get("id_field", "id")
        docs: list[SilverDocumentRecord] = []
        for idx, rec in enumerate(records):
            ext_key = str(rec.get(id_field, idx))
            flat = [(k, v) for k, v in _flatten(rec) if not k.startswith("acl_tags")]
            text_body = "; ".join(f"{k}={v}" for k, v in flat)
            docs.append(
                SilverDocumentRecord(
                    tenant_id=tenant_id,
                    doc_id=compute_doc_id(tenant_id, source_id, ext_key),
                    modality=self.modality,
                    text_body=text_body,
                    content_hash=compute_content_hash(text_body),
                    acl_tags=list(rec.get("acl_tags", [])),
                    metadata_json=json.dumps({"id_field": ext_key, "leaf_count": len(flat)}),
                    processor_ver=self.version,
                )
            )
        return docs

    def chunk(
        self,
        documents: list[SilverDocumentRecord],
        config: dict[str, Any] | None = None,
    ) -> list[GoldChunkRecord]:
        max_chars = int((config or {}).get("max_chars", 800))
        chunks: list[GoldChunkRecord] = []
        for doc in documents:
            if doc.is_deleted:
                continue
            parts = [doc.text_body[i : i + max_chars] for i in range(0, max(len(doc.text_body), 1), max_chars)]
            for idx, part in enumerate(parts):
                chunks.append(
                    GoldChunkRecord(
                        tenant_id=doc.tenant_id,
                        chunk_id=compute_chunk_id(doc.doc_id, idx),
                        doc_id=doc.doc_id,
                        modality=self.modality,
                        chunk_index=idx,
                        chunk_text=part,
                        chunk_hash=compute_chunk_hash(part),
                        cite_ref=f"semistruct:{doc.doc_id[:8]}#{idx}",
                        acl_tags=list(doc.acl_tags),
                        metadata_json=doc.metadata_json,
                    )
                )
        return chunks
