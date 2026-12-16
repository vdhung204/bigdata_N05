import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from validate_existing_tv4_handoff import PARTITIONS, ROWS, hdfs_sizes, parts, parse_quality, quality_rows


class ExistingTV4HandoffTests(unittest.TestCase):
    def test_expected_scope_is_18_partitions(self):
        self.assertEqual(len(PARTITIONS), 18)
        self.assertEqual(ROWS, 89_363_969)

    def test_hdfs_listing_parser(self):
        listing = (
            "Found 3 items\n"
            "drwxr-xr-x   - duong supergroup 0 2026-12-15 10:00 /air_quality/x\n"
            "-rw-r--r-- 1 duong supergroup 100 2026-12-15 10:00 /air_quality/x/part-m-00000\n"
            "-rw-r--r-- 1 duong supergroup 0 2026-12-15 10:00 /air_quality/x/_SUCCESS\n"
        )
        self.assertEqual(hdfs_sizes(listing)["/air_quality/x/part-m-00000"], 100)
        self.assertEqual(parts(listing), {"/air_quality/x/part-m-00000": 100})

    def test_quality_csv_schema(self):
        content = (
            "file_name,year,parameter_code,input_rows,valid_rows,reject_rows,"
            "duplicate_candidates,missing_by_column,qualifier_counts\n"
            "hourly_42101_2023.csv,2023,42101,1855080,1855080,0,0,,\n"
        )
        row = parse_quality(content)
        self.assertEqual(row["input_rows"], "1855080")
        self.assertEqual(row["reject_rows"], "0")

    def test_committed_quality_manifest_reconciles(self):
        rows = quality_rows()
        self.assertEqual(len(rows), 18)
        self.assertEqual(sum(int(x["input_rows"]) for x in rows), ROWS)
        self.assertEqual(sum(int(x["reject_rows"]) for x in rows), 0)


if __name__ == "__main__":
    unittest.main()
