import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "09_Dashboard"))
from airflow_url_security import validate_airflow_base


class AirflowURLSecurityTest(unittest.TestCase):
    def test_remote_http_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "must use HTTPS"):
            validate_airflow_base("http://airflow.example.com")

    def test_remote_https_is_allowed(self):
        self.assertEqual(
            validate_airflow_base("https://airflow.example.com/airflow/"),
            "https://airflow.example.com/airflow",
        )

    def test_loopback_http_is_allowed_for_local_development(self):
        self.assertEqual(validate_airflow_base("http://localhost:8080/"), "http://localhost:8080")
        self.assertEqual(validate_airflow_base("http://127.0.0.1:8080"), "http://127.0.0.1:8080")
        self.assertEqual(validate_airflow_base("http://[::1]:8080"), "http://[::1]:8080")

    def test_credentials_query_and_fragment_are_rejected(self):
        invalid = (
            "http://user:password@localhost:8080",
            "https://airflow.example.com?token=secret",
            "https://airflow.example.com/#fragment",
        )
        for url in invalid:
            with self.subTest(url=url):
                with self.assertRaises(ValueError):
                    validate_airflow_base(url)


if __name__ == "__main__":
    unittest.main()
