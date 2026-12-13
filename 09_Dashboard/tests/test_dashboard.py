import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd
from streamlit.testing.v1 import AppTest

APP = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(APP))
from data_access import _read


class DashboardTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.data = Path(directory.name)
        environment = patch.dict(os.environ, {
            "AQ_DASHBOARD_DATA_DIR": str(self.data), "AQ_DASHBOARD_SCHEMA_FILE": "",
        })
        environment.start()
        self.addCleanup(environment.stop)

    def render(self, page):
        result = AppTest.from_string(f"from views import {page}\n{page}()").run()
        self.assertFalse(result.exception)
        self.assertFalse(result.error)
        return result

    def test_entrypoint_runs_without_export(self):
        result = AppTest.from_file(str(APP / "app.py")).run()
        self.assertFalse(result.exception)
        self.assertIn("Chưa có dữ liệu", result.info[0].value)

    def test_all_six_pages_with_temporary_exports(self):
        location = {"state_code": "01", "county_code": "003", "site_num": "0001"}
        trend = {
            **location, "period_start": "2020-01-01", "granularity": "month",
            "timezone": "GMT", "parameter_code": "88101", "units_of_measure": "µg/m³",
            "mean": 12.5, "min": 10, "max": 15, "count": 4,
        }
        views = {
            "overview": ("kpi", {"station_count": 1, "record_count": 4,
                                 "parameter_count": 1, "valid_pct": 100}),
            "station_map": ("station_map", {**location, "latitude": 30.5, "longitude": -87.6}),
            "trend": ("trend", trend),
            "aqi": ("aqi_events", {**location, "aqi_date": "2020-01-01", "aqi": 30}),
            "quality": ("data_quality", {"scope": "sample", "reject_rows": 0}),
            "pipeline": ("pipeline_status", {
                "run_id": "test-run", "task_id": "upload_raw_hdfs", "status": "success",
                "timestamp": "2020-01-01T12:00:00Z", "log_excerpt": "Test fixture",
            }),
        }
        for _, (name, row) in views.items():
            pd.DataFrame([row]).to_csv(self.data / f"dashboard_{name}.csv", index=False)
        for page in views:
            with self.subTest(page=page):
                result = self.render(page)
                self.assertTrue(result.dataframe)
                if page in {"trend", "aqi"}:
                    self.assertTrue(result.get("plotly_chart"))
                    self.assertTrue(result.get("download_button"))
                if page == "station_map":
                    self.assertTrue(result.get("deck_gl_json_chart"))

        raw = self.data / "dashboard_station_map.csv"
        frame = _read(raw, raw.stat().st_mtime_ns, raw.stat().st_size)
        self.assertEqual(frame.at[0, "state_code"], "01")
        self.assertEqual(frame.at[0, "site_num"], "0001")

    def test_county_filter_on_parquet_and_event_export(self):
        pd.DataFrame([
            {"state_code": "01", "county_code": code, "date_start": "2020-01-01",
             "date_end": "2020-01-02", "duration_days": 2, "max_aqi": 120}
            for code in ("003", "005")
        ]).to_parquet(self.data / "dashboard_aqi_events.parquet", index=False)
        result = self.render("aqi")
        result.multiselect(key="aqi_county_code").select("003").run()
        self.assertFalse(result.exception)
        self.assertEqual(result.dataframe[0].value["county_code"].tolist(), ["003"])
        self.assertTrue(result.get("download_button"))


if __name__ == "__main__":
    unittest.main()
