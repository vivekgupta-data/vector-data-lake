"""Independent Structured Data Processor (CSV, TSV, JSON tables, SQL rows).

Phase 1 production-ready lightweight implementation with:
- Zero-heavy-dependency CSV/TSV/JSON byte parsing (`parse_bytes`)
- Column include/exclude selection and semantic row-card serialization
- Multi-row batch chunking or 1-row-per-chunk deterministic hashing
- Soft-delete (`_is_deleted` / `is_deleted`) and per-row ACL tag propagation
"""

from __future__ import annotations

import csv
import io
import json
from typing import Any

from vdl_core.base_processor import BaseProcessor, register_processor
from vdl_core.hashing import (
    compute_chunk_hash,
    compute_chunk_id,
    compute_content_hash,
    compute_doc_id,
)
from vdl_core.models import (
    GoldChunkRecord,
    Modality,
    SilverDocumentRecord,
    ValidationReport,
)


def _normalize_acl(raw_acl: Any) -> list[str]:
    if raw_acl is None:
        return []
    if isinstance(raw_acl, list):
        return [str(x).strip() for x in raw_acl if str(x).strip()]
    if isinstance(raw_acl, str):
        return [part.strip() for part in raw_acl.split(",") if part.strip()]
    return [str(raw_acl).strip()]


def parse_structured_bytes(
    data: bytes, filename: str, config: dict[str, Any] | None = None
) -> list[dict[str, Any]]:
    """Parse CSV, TSV, or JSON array/object bytes into row dictionaries."""
    cfg = config or {}
    lower = filename.lower()
    text = data.decode(cfg.get("encoding", "utf-8-sig"))

    if lower.endswith(".json"):
        parsed = json.loads(text)
        if isinstance(parsed, list):
            return [dict(item) for item in parsed]
        if isinstance(parsed, dict):
            return [parsed]
        raise ValueError("JSON structured input must be an object or array of objects")

    delimiter = "\t" if lower.endswith(".tsv") else cfg.get("delimiter", ",")
    reader = csv.DictReader(io.StringIO(text), delimiter=delimiter)
    return [dict(row) for row in reader]


@register_processor
class StructuredProcessor(BaseProcessor):
    """Lightweight Phase 1 structured processor converting tabular rows into Gold chunks."""

    modality = Modality.STRUCTURED
    version = "0.2.0"

    def validate(self, input_uri: str, config: dict[str, Any] | None = None) -> ValidationReport:
        supported = (".csv", ".tsv", ".parquet", ".json", "jdbc://", "sql://")
        lower = input_uri.lower()
        valid = any(lower.endswith(ext) or lower.startswith(ext) for ext in supported)
        return ValidationReport(
            valid=valid,
            modality=self.modality,
            errors=[] if valid else [f"Unsupported structured input URI: {input_uri}"],
            metadata={"processor_ver": self.version},
        )

    def transform(
        self,
        tenant_id: str,
        source_id: str,
        records: list[dict[str, Any]],
        config: dict[str, Any] | None = None,
    ) -> list[SilverDocumentRecord]:
        cfg = config or {}
        pk_field = cfg.get("primary_key", "id")
        include_cols = set(cfg["include_columns"]) if cfg.get("include_columns") else None
        exclude_cols = set(cfg.get("exclude_columns", [])) | {"acl_tags", "is_deleted", "_is_deleted"}
        default_acl = _normalize_acl(cfg.get("default_acl_tags"))

        docs: list[SilverDocumentRecord] = []
        for idx, row in enumerate(records):
            ext_key = str(row.get(pk_field, idx))
            is_deleted = bool(row.get("is_deleted") or row.get("_is_deleted") or False)
            row_acl = _normalize_acl(row.get("acl_tags")) or default_acl

            parts: list[str] = []
            kept_cols: list[str] = []
            for k, v in row.items():
                if k in exclude_cols:
                    continue
                if include_cols is not None and k not in include_cols:
                    continue
                if v is None or str(v).strip() == "":
                    continue
                parts.append(f"{k}: {str(v).strip()}")
                kept_cols.append(k)

            text_body = " | ".join(parts) if parts else f"{pk_field}: {ext_key}"
            docs.append(
                SilverDocumentRecord(
                    tenant_id=tenant_id,
                    doc_id=compute_doc_id(tenant_id, source_id, ext_key),
                    modality=self.modality,
                    text_body=text_body,
                    content_hash=compute_content_hash(text_body),
                    acl_tags=row_acl,
                    metadata_json=json.dumps(
                        {
                            "source_id": source_id,
                            "primary_key": ext_key,
                            "columns": kept_cols,
                        },
                        sort_keys=True,
                    ),
                    processor_ver=self.version,
                    is_deleted=is_deleted,
                )
            )
        return docs

    def chunk(
        self,
        documents: list[SilverDocumentRecord],
        config: dict[str, Any] | None = None,
    ) -> list[GoldChunkRecord]:
        cfg = config or {}
        max_chars = int(cfg.get("max_chars", 1000))
        chunks: list[GoldChunkRecord] = []

        for doc in documents:
            if doc.is_deleted:
                continue
            text = doc.text_body
            if len(text) <= max_chars:
                slices = [text]
            else:
                slices = [text[i : i + max_chars] for i in range(0, len(text), max_chars)]

            for idx, part in enumerate(slices):
                chunks.append(
                    GoldChunkRecord(
                        tenant_id=doc.tenant_id,
                        chunk_id=compute_chunk_id(doc.doc_id, idx),
                        doc_id=doc.doc_id,
                        modality=self.modality,
                        chunk_index=idx,
                        chunk_text=part,
                        chunk_hash=compute_chunk_hash(part),
                        cite_ref=f"structured:{doc.doc_id[:8]}#r{idx}",
                        acl_tags=list(doc.acl_tags),
                        metadata_json=doc.metadata_json,
                    )
                )
        return chunks
