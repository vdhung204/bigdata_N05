import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

import pandas as pd
from streamlit.testing.v1 import AppTest

APP = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(APP))
from data_access import _read
from airflow_status import validate_airflow_base
from views import PARAMETER_LABELS, SEVERITY_LABELS


class DashboardTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.data = Path(directory.name)
        environment = patch.dict(os.environ, {
            "AQ_DASHBOARD_DATA_DIR": str(self.data), "AQ_DASHBOARD_SCHEMA_FILE": "",
            "AQ_AIRFLOW_URL": "", "AQ_AIRFLOW_TOKEN": "",
        })
        environment.start()
        self.addCleanup(environment.stop)

    def render(self, page):
        result = AppTest.from_string(f"from views import {page}\n{page}()").run(timeout=20)
        self.assertFalse(result.exception)
        self.assertFalse(result.error)
        return result

    def test_epa_parameter_and_internal_aqi_labels_are_complete(self):
        self.assertEqual(
            set(PARAMETER_LABELS),
            {"42101", "42401", "42602", "44201", "81102", "88101"},
        )
        self.assertIn("PM2.5", PARAMETER_LABELS["88101"])
        self.assertEqual(len(SEVERITY_LABELS), 3)
        self.assertTrue(all("nội bộ" in label for label in SEVERITY_LABELS.values()))

    def test_entrypoint_runs_without_export(self):
        result = AppTest.from_file(str(APP / "app.py")).run(timeout=20)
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

    def test_tv4_export_on_all_six_pages(self):
        archive = APP.parent / "11_Results" / "TV4_DASHBOARD_PM25_2020.zip"
        with ZipFile(archive) as bundle:
            bundle.extractall(self.data)

        overview = self.render("overview")
        self.assertEqual(overview.metric[0].value, "673")
        self.assertEqual(overview.metric[1].value, "7,528,605")

        stations = self.render("station_map")
        self.assertEqual(len(stations.dataframe[0].value), 20987)
        self.assertTrue(stations.get("deck_gl_json_chart"))
        stations.multiselect(key="map_state_code").select("01").run(timeout=30)
        self.assertEqual(set(stations.dataframe[0].value["state_code"]), {"01"})

        trend = self.render("trend")
        trend_rows = trend.dataframe[0].value
        self.assertEqual(len(trend_rows), 5484)
        self.assertEqual(trend_rows["count"].sum(), 7528605)
        self.assertEqual(set(trend_rows["granularity"]), {"month"})
        self.assertTrue(trend.get("plotly_chart"))
        self.assertTrue(trend.get("download_button"))

        aqi = self.render("aqi")
        self.assertEqual(len(aqi.dataframe[0].value), 14326)
        aqi.multiselect(key="aqi_start_year").select("2025").run(timeout=30)
        self.assertFalse(aqi.exception)
        self.assertEqual(set(aqi.dataframe[0].value["start_year"]), {2025})
        self.assertTrue(aqi.get("download_button"))

        quality = self.render("quality")
        self.assertEqual(quality.dataframe[0].value["input_rows"].iat[0], 7528605)
        self.assertEqual(quality.dataframe[0].value["reject_rows"].iat[0], 0)
        status = self.render("pipeline")
        self.assertEqual(status.dataframe[0].value["component"].tolist(), ["pig"])
        self.assertEqual(status.dataframe[0].value["status"].tolist(), ["SUCCESS"])

    def test_hive_detail_reads_selected_partition(self):
        for grain, period in (("hour", "2020-02-01 02:00:00"), ("day", "2020-02-01"), ("year", "2020-01-01")):
            for code in ("81102", "88101"):
                partition = (self.data / "dashboard_trend_detail" / f"granularity={grain}"
                             / "year=2020" / f"parameter_code={code}" / "state_code=01")
                partition.mkdir(parents=True)
                pd.DataFrame([{
                    "county_code": "003", "period_start": period, "parameter_name": "Particulates",
                    "units_of_measure": "µg/m³", "sample_count": 3,
                    "mean_measurement": 10.0, "min_measurement": 4.0, "max_measurement": 16.0,
                }]).to_parquet(partition / "data.parquet", index=False)
        pd.DataFrame([{
            "year_month": "2020-02", "parameter_code": "88101", "units_of_measure": "µg/m³",
            "sample_count": 3, "mean_measurement": 10.0, "min_measurement": 4.0, "max_measurement": 16.0,
        }]).to_parquet(self.data / "dashboard_trend.parquet", index=False)
        result = self.render("trend")
        for grain in ("hour", "day", "year"):
            result.selectbox(key="trend_grain").select(grain).run()
            result.selectbox(key=f"trend_{grain}_parameter_code").select("81102").run()
            self.assertFalse(result.error)
            self.assertFalse(result.exception)
            [row] = result.dataframe[0].value.to_dict("records")
            self.assertEqual((row["granularity"], row["parameter_code"], row["state_code"], row["count"]),
                             (grain, "81102", "01", 3))
            self.assertTrue(result.get("plotly_chart"))
            self.assertTrue(result.get("download_button"))

    def test_hive_aqi_daily_includes_days_below_event_threshold(self):
        partition = self.data / "dashboard_aqi_daily" / "year=2020"
        partition.mkdir(parents=True)
        pd.DataFrame([
            {"state_code": "01", "county_code": "003", "aqi_date": "2020-02-01",
             "aqi": 36, "defining_site": "01-003-0001"},
        ]).to_parquet(partition / "000000_0", index=False)
        result = self.render("aqi")
        result.radio[0].set_value("AQI theo ngày").run()
        self.assertFalse(result.error)
        self.assertEqual(result.dataframe[0].value["aqi"].tolist(), [36])
        self.assertEqual(result.dataframe[0].value["state_code"].tolist(), ["01"])
        self.assertTrue(result.get("download_button"))

    def test_airflow_url_requires_https_for_remote_hosts(self):
        with self.assertRaisesRegex(ValueError, "must use HTTPS"):
            validate_airflow_base("http://airflow.example.com")
        self.assertEqual(
            validate_airflow_base("https://airflow.example.com/airflow/"),
            "https://airflow.example.com/airflow",
        )

    def test_airflow_url_allows_http_only_for_loopback(self):
        self.assertEqual(validate_airflow_base("http://localhost:8080/"), "http://localhost:8080")
        self.assertEqual(validate_airflow_base("http://127.0.0.1:8080"), "http://127.0.0.1:8080")
        self.assertEqual(validate_airflow_base("http://[::1]:8080"), "http://[::1]:8080")

    def test_airflow_latest_run_and_task_states(self):
        run = {"dag_run_id": "manual__2026-12-13T09:00:00+00:00", "state": "running",
               "start_date": "2026-12-13T09:00:00Z", "end_date": None}
        tasks = [{"task_id": "verify_flume_logs", "state": "up_for_retry", "try_number": 2}]
        with patch.dict(os.environ, {"AQ_AIRFLOW_URL": "https://airflow.test", "AQ_AIRFLOW_TOKEN": "test.jwt"}):
            with patch("airflow_status._get", side_effect=[{"dag_runs": [run]}, {"task_instances": tasks}]) as get:
                result = self.render("pipeline")
        self.assertEqual(result.metric[0].value, "running")
        self.assertEqual(result.dataframe[0].value["Trạng thái"].tolist(), ["up_for_retry"])
        self.assertEqual(get.call_args_list[0].kwargs, {"limit": 1, "order_by": "-run_after"})
        self.assertIn("manual__2026-12-13T09%3A00%3A00%2B00%3A00/taskInstances",
                      get.call_args_list[1].args[1])


    def test_tv4_full_export_18_partitions_on_all_six_pages(self):
        export_value = os.environ.get("AQ_DASHBOARD_FULL_EXPORT_DIR")
        if not export_value:
            self.skipTest("Set AQ_DASHBOARD_FULL_EXPORT_DIR to the TV4 18-partition export")
        export = Path(export_value).expanduser().resolve()
        self.assertTrue(export.is_dir(), f"Missing TV4 export: {export}")

        def read_view(view):
            folder = export / view
            self.assertTrue(folder.is_dir(), f"Missing view directory: {view}")
            parts = sorted(
                part for part in folder.iterdir()
                if part.is_file()
                and part.suffix in {"", ".parquet"}
                and not part.name.startswith((".", "_"))
            )
            self.assertTrue(parts, f"No Parquet parts for {view}")
            return pd.concat([pd.read_parquet(part) for part in parts], ignore_index=True)

        kpi = read_view("dashboard_kpi")
        stations = read_view("dashboard_station_map")
        trend_data = read_view("dashboard_trend")
        events = read_view("dashboard_aqi_events")
        quality_data = read_view("dashboard_data_quality")
        pipeline_data = read_view("dashboard_pipeline_status")

        self.assertEqual(len(kpi), 1)
        self.assertTrue({"state_code", "county_code", "site_num", "latitude", "longitude"}.issubset(stations))
        self.assertTrue({
            "year_month", "parameter_code", "units_of_measure", "sample_count",
            "mean_measurement", "min_measurement", "max_measurement",
        }.issubset(trend_data))
        self.assertEqual(len(events), 14326)
        self.assertEqual(events["event_id"].nunique(), 14326)
        self.assertEqual(len(quality_data), 18)
        self.assertEqual(pd.to_numeric(quality_data["input_rows"]).sum(), 89363969)
        self.assertEqual(pd.to_numeric(quality_data["valid_rows"]).sum(), 89363969)
        self.assertEqual(pd.to_numeric(quality_data["reject_rows"]).sum(), 0)
        self.assertEqual(pd.to_numeric(quality_data["duplicate_candidates"]).sum(), 0)
        self.assertEqual(len(pipeline_data), 18)
        self.assertEqual(set(pipeline_data["component"].astype(str)), {"pig"})
        self.assertEqual(set(pipeline_data["status"].astype(str)), {"SUCCESS"})

        with patch.dict(os.environ, {"AQ_DASHBOARD_DATA_DIR": str(export)}):
            overview = self.render("overview")
            self.assertTrue(overview.metric)
            station_page = self.render("station_map")
            self.assertTrue(station_page.get("deck_gl_json_chart"))
            trend_page = self.render("trend")
            self.assertTrue(trend_page.get("plotly_chart"))
            self.assertTrue(trend_page.get("download_button"))
            aqi_page = self.render("aqi")
            self.assertTrue(aqi_page.get("plotly_chart"))
            self.assertTrue(aqi_page.get("download_button"))
            quality_page = self.render("quality")
            self.assertTrue(quality_page.dataframe)
            pipeline_page = self.render("pipeline")
            self.assertTrue(pipeline_page.dataframe)


if __name__ == "__main__":
    unittest.main()
