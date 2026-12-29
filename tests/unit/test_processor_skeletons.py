"""Unit & architectural guardrail tests for all 5 independent processor modules."""

from __future__ import annotations

import ast
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
for p in [
    ROOT / "packages/core",
    ROOT / "packages/processors/vdl_proc_structured",
    ROOT / "packages/processors/vdl_proc_semistructured",
    ROOT / "packages/processors/vdl_proc_text",
    ROOT / "packages/processors/vdl_proc_image",
    ROOT / "packages/processors/vdl_proc_video",
]:
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

import vdl_proc_image  # noqa: F401
import vdl_proc_semistructured  # noqa: F401
import vdl_proc_structured  # noqa: F401
import vdl_proc_text  # noqa: F401
import vdl_proc_video  # noqa: F401
from vdl_core.base_processor import get_processor, list_processors
from vdl_core.models import Modality


class TestProcessorModules(unittest.TestCase):
    def test_all_five_modalities_registered(self) -> None:
        registered = list_processors()
        self.assertEqual(
            set(registered.keys()),
            {"structured", "semi_structured", "text", "image", "video"},
        )

    def test_structured_processor_end_to_end(self) -> None:
        proc = get_processor(Modality.STRUCTURED)
        self.assertTrue(proc.validate("s3a://lake/orders.csv").valid)
        self.assertFalse(proc.validate("s3a://lake/movie.mp4").valid)

        docs = proc.transform(
            tenant_id="acme",
            source_id="erp",
            records=[{"id": "ORD-1", "customer": "Alice", "amount": 420, "acl_tags": ["sales"]}],
            config={"primary_key": "id"},
        )
        chunks = proc.chunk(docs)
        self.assertEqual(len(docs), 1)
        self.assertEqual(len(chunks), 1)
        self.assertIn("customer: Alice", chunks[0].chunk_text)
        self.assertEqual(chunks[0].acl_tags, ["sales"])

    def test_semistructured_processor_flattens_nested_json(self) -> None:
        proc = get_processor(Modality.SEMI_STRUCTURED)
        self.assertTrue(proc.validate("local://events.json").valid)
        docs = proc.transform(
            tenant_id="acme",
            source_id="logs",
            records=[{"id": "evt-9", "service": "billing", "meta": {"region": "eastus", "ok": True}}],
            config={"id_field": "id"},
        )
        chunks = proc.chunk(docs)
        self.assertEqual(len(chunks), 1)
        self.assertIn("meta.region=eastus", chunks[0].chunk_text)

    def test_image_and_video_are_lightweight_skeleton_stubs(self) -> None:
        for mod in (Modality.IMAGE, Modality.VIDEO):
            proc = get_processor(mod)
            with self.assertRaises(NotImplementedError):
                proc.validate("local://sample.bin")
            with self.assertRaises(NotImplementedError):
                proc.transform("acme", "src", [])
            with self.assertRaises(NotImplementedError):
                proc.chunk([])

    def test_no_cross_imports_between_processor_packages(self) -> None:
        """Architectural guardrail: changing one modality must never break another."""
        proc_names = [
            "vdl_proc_structured",
            "vdl_proc_semistructured",
            "vdl_proc_text",
            "vdl_proc_image",
            "vdl_proc_video",
        ]
        proc_root = ROOT / "packages" / "processors"
        for pkg in proc_names:
            others = set(proc_names) - {pkg}
            for py_file in (proc_root / pkg).rglob("*.py"):
                tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
                for node in ast.walk(tree):
                    if isinstance(node, ast.Import):
                        for alias in node.names:
                            top = alias.name.split(".")[0]
                            self.assertNotIn(top, others, f"{py_file} imports sibling {top}")
                    elif isinstance(node, ast.ImportFrom) and node.module:
                        top = node.module.split(".")[0]
                        self.assertNotIn(top, others, f"{py_file} imports sibling {top}")


if __name__ == "__main__":
    unittest.main()
