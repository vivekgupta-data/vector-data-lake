"""Deterministic identifiers and SHA-256 content hashes for idempotent upserts.

Matches Section 5.2 of the Architecture & Implementation Plan:
- doc_id       = sha256(tenant_id + source_id + external_key)
- chunk_id     = sha256(doc_id + chunk_index)
- content_hash = sha256(normalized_doc_text)
- chunk_hash   = sha256(normalized_chunk_text)
"""

from __future__ import annotations

import hashlib
import re

_WHITESPACE_RE = re.compile(r"\s+")


def normalize_text(text: str) -> str:
    """Collapse redundant whitespace for stable change-detection hashing."""
    return _WHITESPACE_RE.sub(" ", text.strip())


def _sha256_hex(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def compute_doc_id(tenant_id: str, source_id: str, external_key: str) -> str:
    """Return a deterministic document ID scoped to tenant and source."""
    return _sha256_hex(f"{tenant_id.strip()}::{source_id.strip()}::{external_key.strip()}")


def compute_chunk_id(doc_id: str, chunk_index: int) -> str:
    """Return a stable chunk ID so updates overwrite instead of duplicating."""
    if chunk_index < 0:
        raise ValueError("chunk_index must be non-negative")
    return _sha256_hex(f"{doc_id.strip()}::{chunk_index}")


def compute_content_hash(text: str) -> str:
    """Return SHA-256 digest of normalized full document text."""
    return _sha256_hex(normalize_text(text))


def compute_chunk_hash(chunk_text: str) -> str:
    """Return SHA-256 digest of normalized chunk text for embedding deduplication."""
    return _sha256_hex(normalize_text(chunk_text))
