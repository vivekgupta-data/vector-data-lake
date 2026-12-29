# Lakehouse Jobs (Phase 1)

Will hold shared PySpark + Delta Lake Medallion scripts:
- `jobs/bronze_ingest.py` — Append-only raw snapshot + checksum manifest
- `jobs/silver_transform.py` — Invokes selected `BaseProcessor` plugin → Delta `MERGE`
- `jobs/gold_chunk_publish.py` — Scoped re-chunking + orphan chunk cleanup (`WHEN NOT MATCHED BY SOURCE DELETE`)
- `jobs/vector_sync_cdf.py` — Delta CDF collapse → `patch_metadata()` / `embed + upsert()` / `delete()`
- `maintenance/` — Scheduled `OPTIMIZE` / `VACUUM` jobs
