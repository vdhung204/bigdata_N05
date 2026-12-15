"""Validate the URL used for authenticated Airflow REST API requests."""

from urllib.parse import urlsplit


def validate_airflow_base(base: str) -> str:
    """Require TLS for remote Airflow APIs; allow plain HTTP only on loopback."""
    origin = urlsplit(base)
    if (
        origin.scheme not in {"http", "https"} or not origin.hostname
        or origin.username or origin.password or origin.query or origin.fragment
    ):
        raise ValueError("Invalid Airflow URL")
    if origin.scheme == "http" and origin.hostname.lower() not in {"localhost", "127.0.0.1", "::1"}:
        raise ValueError("Remote Airflow connections must use HTTPS because the request carries a Bearer token")
    return base.rstrip("/")
