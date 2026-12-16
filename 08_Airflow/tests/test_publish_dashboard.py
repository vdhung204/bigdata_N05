import hashlib
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from publish_dashboard import OPTIONAL_VIEWS, REQUIRED_VIEWS, main, validate_bundle


class PublishDashboardTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def make_bundle(self, directory, views=REQUIRED_VIEWS):
        directory.mkdir(parents=True, exist_ok=True)
        for view in views:
            folder = directory / view
            folder.mkdir(parents=True, exist_ok=True)
            (folder / "000000_0").write_bytes(b"parquet-part-placeholder")
        return directory

    def test_six_core_views_are_sufficient(self):
        bundle = self.make_bundle(self.root / "bundle")
        validate_bundle(bundle)

    def test_missing_core_view_is_rejected(self):
        bundle = self.make_bundle(self.root / "bundle")
        (bundle / REQUIRED_VIEWS[-1]).rename(bundle / "missing_pipeline_status")
        with self.assertRaisesRegex(ValueError, "dashboard_pipeline_status"):
            validate_bundle(bundle)

    def test_optional_view_is_validated_when_present(self):
        bundle = self.make_bundle(self.root / "bundle")
        optional = bundle / OPTIONAL_VIEWS[0]
        optional.mkdir()
        (optional / "000000_0").write_bytes(b"")
        with self.assertRaisesRegex(ValueError, OPTIONAL_VIEWS[0]):
            validate_bundle(bundle)

    def test_local_host_export_is_copied_and_reused(self):
        source = self.make_bundle(self.root / "source")
        optional = source / OPTIONAL_VIEWS[1]
        optional.mkdir()
        (optional / "000000_0").write_bytes(b"optional-parquet")
        export_root = self.root / "published"
        run_id = "tv4-full-20261215T162455Z"
        target = export_root / (
            "run-" + hashlib.sha256(run_id.encode()).hexdigest()[:20]
        )
        environment = {
            "AQ_RUN_ID": run_id,
            "AQ_DATA_ROOT": str(self.root / "data"),
            "AQ_DASHBOARD_EXPORT_ROOT": str(export_root),
            "AQ_DASHBOARD_SOURCE_DIR": str(source),
            "AQ_DASHBOARD_EXPORT_SCRIPT": "",
        }
        with patch.dict(os.environ, environment):
            main()
            main()
        validate_bundle(target)
        self.assertTrue((target / OPTIONAL_VIEWS[1] / "000000_0").is_file())
        self.assertFalse((target / OPTIONAL_VIEWS[0]).exists())


if __name__ == "__main__":
    unittest.main()
