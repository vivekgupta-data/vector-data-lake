"""Independent Semi-Structured Data Processor (JSON, JSONL, XML, structured logs).

Phase 1 production-ready lightweight implementation with:
- Zero-heavy-dependency parsing for JSON, JSONL/NDJSON, XML (stdlib), and `.log`
- Recursive nested flattening with entity-preserving overlap chunking
- Soft-delete and per-record ACL tag propagation
"""

from __future__ import annotations

import json
import xml.etree.ElementTree as ET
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


def _xml_elem_to_dict(elem: ET.Element) -> dict[str, Any]:
    result: dict[str, Any] = {}
    if elem.attrib:
        for k, v in elem.attrib.items():
            result[f"@{k}"] = v
    children = list(elem)
    if children:
        for child in children:
            child_val = _xml_elem_to_dict(child)
            val: Any = child_val if len(child_val) > 1 or list(child) or child.attrib else child_val.get("#text", "")
            if child.tag in result:
                existing = result[child.tag]
                if not isinstance(existing, list):
                    result[child.tag] = [existing]
                result[child.tag].append(val)
            else:
                result[child.tag] = val
    text = (elem.text or "").strip()
    if text:
        result["#text"] = text
    return result


def parse_semistructured_bytes(
    data: bytes, filename: str, config: dict[str, Any] | None = None
) -> list[dict[str, Any]]:
    """Parse JSON, JSONL/NDJSON, XML, or line-delimited log bytes into records."""
    cfg = config or {}
    lower = filename.lower()
    text = data.decode(cfg.get("encoding", "utf-8-sig")).strip()
    if not text:
        return []

    if lower.endswith((".jsonl", ".ndjson")):
        return [json.loads(line) for line in text.splitlines() if line.strip()]

    if lower.endswith(".json"):
        parsed = json.loads(text)
        if isinstance(parsed, list):
            return [dict(item) for item in parsed]
        if isinstance(parsed, dict):
            return [parsed]
        return [{"value": parsed}]

    if lower.endswith(".xml"):
        root = ET.fromstring(text)
        children = list(root)
        if children and len({c.tag for c in children}) == 1:
            return [_xml_elem_to_dict(c) for c in children]
        return [_xml_elem_to_dict(root)]

    # Fallback for `.log` files: parse JSON lines if valid, else wrap raw log line
    records: list[dict[str, Any]] = []
    for idx, line in enumerate(text.splitlines()):
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith("{") and stripped.endswith("}"):
            try:
                records.append(json.loads(stripped))
                continue
            except json.JSONDecodeError:
                pass
        records.append({"line_no": idx + 1, "message": stripped})
    return records


def _split_with_overlap(text: str, max_chars: int, overlap: int) -> list[str]:
    if len(text) <= max_chars:
        return [text]
    step = max(max_chars - overlap, 1)
    chunks: list[str] = []
    start = 0
    while start < len(text):
        chunks.append(text[start : start + max_chars])
        if start + max_chars >= len(text):
            break
        start += step
    return chunks


@register_processor
class SemiStructuredProcessor(BaseProcessor):
    """Lightweight Phase 1 processor flattening JSON/XML/log payloads into Gold chunks."""

    modality = Modality.SEMI_STRUCTURED
    version = "0.2.0"

    def validate(self, input_uri: str, config: dict[str, Any] | None = None) -> ValidationReport:
        supported = (".json", ".jsonl", ".ndjson", ".xml", ".log")
        valid = any(input_uri.lower().endswith(ext) for ext in supported)
        return ValidationReport(
            valid=valid,
            modality=self.modality,
            errors=[] if valid else [f"Unsupported semi-structured input URI: {input_uri}"],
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
        id_field = cfg.get("id_field", "id")
        default_acl = [str(x).strip() for x in cfg.get("default_acl_tags", []) if str(x).strip()]

        docs: list[SilverDocumentRecord] = []
        for idx, rec in enumerate(records):
            ext_key = str(rec.get(id_field, idx))
            is_deleted = bool(rec.get("is_deleted") or rec.get("_is_deleted") or False)
            raw_acl = rec.get("acl_tags", default_acl)
            acl_tags = [str(x).strip() for x in raw_acl] if isinstance(raw_acl, list) else default_acl

            flat = [
                (k, v)
                for k, v in _flatten(rec)
                if k not in {"is_deleted", "_is_deleted"} and not k.startswith("acl_tags")
            ]
            text_body = "; ".join(f"{k}={v}" for k, v in flat if v is not None)
            if not text_body:
                text_body = f"{id_field}={ext_key}"

            docs.append(
                SilverDocumentRecord(
                    tenant_id=tenant_id,
                    doc_id=compute_doc_id(tenant_id, source_id, ext_key),
                    modality=self.modality,
                    text_body=text_body,
                    content_hash=compute_content_hash(text_body),
                    acl_tags=acl_tags,
                    metadata_json=json.dumps(
                        {"source_id": source_id, "id_field": ext_key, "leaf_count": len(flat)},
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
        max_chars = int(cfg.get("max_chars", 800))
        overlap = int(cfg.get("overlap_chars", 80))
        chunks: list[GoldChunkRecord] = []

        for doc in documents:
            if doc.is_deleted:
                continue
            parts = _split_with_overlap(doc.text_body, max_chars=max_chars, overlap=overlap)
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
                        cite_ref=f"semistruct:{doc.doc_id[:8]}#c{idx}",
                        acl_tags=list(doc.acl_tags),
                        metadata_json=doc.metadata_json,
                    )
                )
        return chunks
