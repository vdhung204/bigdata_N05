"""Read the latest DAG run and its task instances from the Airflow public API."""

import os
from urllib.parse import quote, urlsplit

import requests
import streamlit as st

DAG_ID = "epa_air_quality_pipeline"
TASK_COLUMNS = {
    "task_id": "Tác vụ",
    "state": "Trạng thái",
    "start_date": "Bắt đầu",
    "end_date": "Kết thúc",
    "duration": "Thời lượng (giây)",
    "try_number": "Lần thử",
}


def validate_airflow_base(base):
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


def _get(base, path, token, **params):
    response = requests.get(
        f"{base}/api/v2/{path}", params=params,
        headers={"Authorization": f"Bearer {token}"},
        timeout=5, allow_redirects=False,
    )
    if response.status_code != 200:
        raise requests.HTTPError(f"Airflow API HTTP {response.status_code}")
    return response.json()


@st.cache_data(ttl=15, show_spinner=False)
def _latest(base, token):
    dag = f"dags/{quote(DAG_ID, safe='')}"
    runs = _get(base, f"{dag}/dagRuns", token, limit=1, order_by="-run_after")["dag_runs"]
    if not runs:
        return None, []
    run = runs[0]
    run_id = quote(run["dag_run_id"], safe="")
    instances = _get(base, f"{dag}/dagRuns/{run_id}/taskInstances", token, limit=100)["task_instances"]
    return (
        {column: run.get(column) for column in ("dag_run_id", "state", "start_date", "end_date")},
        [{label: task.get(column) for column, label in TASK_COLUMNS.items()} for task in instances],
    )


def show_latest_airflow():
    st.subheader("Lượt chạy Airflow gần nhất")
    base = os.environ.get("AQ_AIRFLOW_URL", "").rstrip("/")
    token = os.environ.get("AQ_AIRFLOW_TOKEN", "")
    if not base or not token:
        st.info("Dashboard chưa được cấu hình kết nối Airflow.")
        return
    try:
        base = validate_airflow_base(base)
        run, tasks = _latest(base, token)
    except (requests.RequestException, KeyError, TypeError, ValueError):
        st.warning("Chưa đọc được trạng thái Airflow. Kiểm tra URL và quyền đọc của token.")
        return
    if run is None:
        st.info("Airflow chưa ghi nhận lượt chạy DAG này.")
        return

    st.write(run["dag_run_id"])
    status, start, end = st.columns(3)
    status.metric("Trạng thái DAG", run["state"] or "Chưa có")
    start.caption(f"Bắt đầu · {run['start_date'] or 'Chưa bắt đầu'}")
    end.caption(f"Kết thúc · {run['end_date'] or 'Chưa kết thúc'}")
    if tasks:
        st.dataframe(tasks, hide_index=True)
    path = f"dags/{quote(DAG_ID, safe='')}/runs/{quote(run['dag_run_id'], safe='')}"
    st.link_button("Mở lượt chạy và log tác vụ trong Airflow", f"{base}/{path}")
