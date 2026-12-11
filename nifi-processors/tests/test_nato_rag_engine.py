import sys
import unittest
from pathlib import Path

_UP = Path(__file__).resolve().parents[1] / "upload"
if _UP.as_posix() not in sys.path:
    sys.path.insert(0, _UP.as_posix())

from nato_rag_engine import chunk_plain_text, chunks_from_glossary_json

_REPO_GLOSSARY = (
    Path(__file__).resolve().parents[2]
    / "cdw-analyse/ontology/nato_aap06_glossary.json"
)


class TestNatoRagEngine(unittest.TestCase):
    def test_chunk_plain_text_emits_ids(self):
        text = "Alpha paragraph.\n\nBeta paragraph with more words " * 20
        chunks = chunk_plain_text(text, source_id="TEST:DOC", max_tokens=50, overlap_ratio=0.1)
        self.assertGreater(len(chunks), 0)
        self.assertTrue(chunks[0]["chunk_id"].startswith("TEST:DOC"))

    def test_glossary_from_repo_if_present(self):
        if not _REPO_GLOSSARY.is_file():
            self.skipTest("glossary not in workspace")
        data = _REPO_GLOSSARY.read_bytes()
        rows = chunks_from_glossary_json(data)
        self.assertGreater(len(rows), 0)
        self.assertIn("text", rows[0])


if __name__ == "__main__":
    unittest.main()