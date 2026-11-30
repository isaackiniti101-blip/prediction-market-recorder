import json
import tempfile
import unittest
from pathlib import Path

from public_collect.merge import merge_dir


class MergeLocalTests(unittest.TestCase):
    def test_manifest_shard_merge_offline_task(self):
        # Use combinatorial reduce path with synthetic shard files (no network).
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for index, rows in enumerate(
                [
                    [
                        {
                            "task": "polymarket_combinatorial",
                            "item_id": "a",
                            "flag_sum_below_one": True,
                            "gap_to_one": "0.2",
                        }
                    ],
                    [
                        {
                            "task": "polymarket_combinatorial",
                            "item_id": "b",
                            "flag_sum_below_one": False,
                            "gap_to_one": None,
                        }
                    ],
                ]
            ):
                path = root / f"shard-{index:03d}.jsonl"
                with path.open("w", encoding="utf-8") as fh:
                    for row in rows:
                        fh.write(json.dumps(row) + "\n")
                (root / f"shard-{index:03d}.meta.json").write_text(
                    json.dumps(
                        {
                            "task": "polymarket_combinatorial",
                            "shard_index": index,
                            "shard_count": 2,
                        }
                    )
                )
            report = merge_dir(root, task_name="polymarket_combinatorial")
            self.assertEqual(report["records"], 2)
            self.assertEqual(report["reduce"]["flagged_sum_below_one"], 1)


if __name__ == "__main__":
    unittest.main()
