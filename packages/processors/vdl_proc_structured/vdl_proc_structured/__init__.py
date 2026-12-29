"""Independent Structured Data Processor (CSV, SQL rows, Parquet) — Phase 1 priority."""

from __future__ import annotations

import json
from typing import Any

from vdl_core.base_processor import BaseProcessor, register_processor
from vdl_core.hashing import compute_chunk_hash, compute_chunk_id, compute_content_hash, compute_doc_id
from vdl_core.models import GoldChunkRecord, Modality, SilverDocumentRecord, ValidationReport


@register_processor
class StructuredProcessor(BaseProcessor):
    """Lightweight Phase 0/1 scaffold converting tabular rows into semantic cards."""

    modality = Modality.STRUCTURED
    version = "0.1.0"

    def validate(self, input_uri: str, config: dict[str, Any] | None = None) -> ValidationReport:
        supported = (".csv", ".tsv", ".parquet", "jdbc://", "sql://")
        valid = any(input_uri.lower().endswith(ext) or input_uri.lower().startswith(ext) for ext in supported)
        return ValidationReport(
            valid=valid,
            modality=self.modality,
            errors=[] if valid else [f"Unsupported structured input URI: {input_uri}"],
        )

    def transform(
        self,
        tenant_id: str,
        source_id: str,
        records: list[dict[str, Any]],
        config: dict[str, Any] | None = None,
    ) -> list[SilverDocumentRecord]:
        pk_field = (config or {}).get("primary_key", "id")
        docs: list[SilverDocumentRecord] = []
        for idx, row in enumerate(records):
            ext_key = str(row.get(pk_field, idx))
            text_body = " | ".join(f"{k}: {v}" for k, v in row.items() if k != "acl_tags")
            docs.append(
                SilverDocumentRecord(
                    tenant_id=tenant_id,
                    doc_id=compute_doc_id(tenant_id, source_id, ext_key),
                    modality=self.modality,
                    text_body=text_body,
                    content_hash=compute_content_hash(text_body),
                    acl_tags=list(row.get("acl_tags", [])),
                    metadata_json=json.dumps({"primary_key": ext_key, "columns": list(row.keys())}),
                    processor_ver=self.version,
                )
            )
        return docs

    def chunk(
        self,
        documents: list[SilverDocumentRecord],
        config: dict[str, Any] | None = None,
    ) -> list[GoldChunkRecord]:
        chunks: list[GoldChunkRecord] = []
        for doc in documents:
            if doc.is_deleted:
                continue
            chunks.append(
                GoldChunkRecord(
                    tenant_id=doc.tenant_id,
                    chunk_id=compute_chunk_id(doc.doc_id, 0),
                    doc_id=doc.doc_id,
                    modality=self.modality,
                    chunk_index=0,
                    chunk_text=doc.text_body,
                    chunk_hash=compute_chunk_hash(doc.text_body),
                    cite_ref=f"structured:{doc.doc_id[:8]}",
                    acl_tags=list(doc.acl_tags),
                    metadata_json=doc.metadata_json,
                )
            )
        return chunks
