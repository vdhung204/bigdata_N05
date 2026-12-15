import os
import subprocess
import tempfile
import unittest
import zipfile
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "verify_outputs.sh"


class VerifyOutputsTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.data = self.root / "data"
        downloads = self.data / "downloads"
        downloads.mkdir(parents=True)
        self.csv_bytes = b"hourly,pm10\n1,12.5\n"
        with zipfile.ZipFile(downloads / "hourly_81102_2020.zip", "w") as archive:
            archive.writestr("hourly_81102_2020.csv", self.csv_bytes)

        bindir = self.root / "bin"
        bindir.mkdir()
        hdfs = bindir / "hdfs"
        hdfs.write_text(
            """#!/usr/bin/env bash
set -euo pipefail
if [[ "$1" == "dfs" && "$2" == "-stat" ]]; then
  case "$4" in
    */hourly_88101_2020.csv) echo 2078803463 ;;
    */hourly_81102_2020.csv) echo "$FAKE_PM10_BYTES" ;;
    *) exit 1 ;;
  esac
elif [[ "$1" == "dfs" && "$2" == "-count" ]]; then
  case "$3" in
    /air_quality/raw/daily_aqi) echo "0 6 158120402 /air_quality/raw/daily_aqi" ;;
    /air_quality/metadata) echo "0 2 166715936 /air_quality/metadata" ;;
    *) exit 1 ;;
  esac
elif [[ "$1" == "fsck" ]]; then
  echo "Status: HEALTHY"
else
  exit 1
fi
""",
            encoding="utf-8",
        )
        hdfs.chmod(0o755)
        self.env = {
            **os.environ,
            "PATH": str(bindir) + os.pathsep + os.environ["PATH"],
            "HOME": str(self.root),
            "AQ_DATA_ROOT": str(self.data),
            "FAKE_PM10_BYTES": str(len(self.csv_bytes)),
        }

    def run_verifier(self, scope):
        return subprocess.run(
            ["bash", str(SCRIPT), scope],
            env=self.env,
            capture_output=True,
            text=True,
            check=False,
        )

    def test_sample_pm_checks_pm10_against_uncompressed_zip_size(self):
        result = self.run_verifier("sample_pm")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("PM10 sample verified", result.stdout)
        self.assertIn("TV2_VERIFY_OK scope=sample_pm", result.stdout)

    def test_sample_pm_rejects_wrong_pm10_hdfs_size(self):
        self.env["FAKE_PM10_BYTES"] = str(len(self.csv_bytes) + 1)
        result = self.run_verifier("sample_pm")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("PM10 sample size mismatch", result.stderr)


if __name__ == "__main__":
    unittest.main()
