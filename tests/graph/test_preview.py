import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scripts.graph import preview


class PreviewTests(unittest.TestCase):
    def test_local_path_handles_plain_and_file_uri(self) -> None:
        self.assertEqual(preview.local_path("some/dir"), Path("some/dir"))
        uri = Path(__file__).resolve().as_uri()
        self.assertEqual(preview.local_path(uri), Path(__file__).resolve())

    def test_draw_preview_renders_directed_edges_and_isolated_nodes(self) -> None:
        tree = preview.draw_preview([("p1", "p2"), ("p2", "p3")], [], 42)
        root = tree.getroot()
        self.assertEqual(root.tag, "svg")
        xml_text = "".join(root.itertext())
        self.assertIn("42", xml_text)
        self.assertIn("p1", xml_text)

        empty_tree = preview.draw_preview([], ["solo-1"], 0)
        empty_text = "".join(empty_tree.getroot().itertext())
        self.assertIn("solo-1", empty_text)

    def test_main_writes_svg_from_local_published_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp) / "run"
            (run_dir / "manifest").mkdir(parents=True)
            (run_dir / "edges" / "internal").mkdir(parents=True)
            (run_dir / "nodes").mkdir(parents=True)

            (run_dir / "manifest" / "graph_manifest.json").write_text(
                json.dumps(
                    {
                        "validation_status": "SUCCESS",
                        "counts": {"published_edge_count": 1},
                    }
                ),
                encoding="utf-8",
            )
            (run_dir / "edges" / "internal" / "part-00000.json").write_text(
                json.dumps({"citing_paper_id": "a", "cited_paper_id": "b"}) + "\n",
                encoding="utf-8",
            )
            output_svg = Path(tmp) / "nested" / "preview.svg"
            with mock.patch.object(
                sys,
                "argv",
                ["preview", "--run-dir", str(run_dir), "--output", str(output_svg)],
            ):
                preview.main()

            self.assertTrue(output_svg.exists())
            content = output_svg.read_text(encoding="utf-8")
            self.assertIn("<svg", content)
            self.assertIn("a → b", content)

    def test_main_rejects_unpublishable_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp) / "run"
            (run_dir / "manifest").mkdir(parents=True)
            (run_dir / "manifest" / "graph_manifest.json").write_text(
                json.dumps(
                    {
                        "validation_status": "FAILED",
                        "counts": {"published_edge_count": 0},
                    }
                ),
                encoding="utf-8",
            )
            output_svg = Path(tmp) / "preview.svg"
            with mock.patch.object(
                sys,
                "argv",
                ["preview", "--run-dir", str(run_dir), "--output", str(output_svg)],
            ):
                with self.assertRaises(SystemExit) as ctx:
                    preview.main()
            self.assertEqual(ctx.exception.code, 1)


if __name__ == "__main__":
    unittest.main()
