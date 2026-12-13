"""Load a single local Hive export for each view."""

import json
import os
from pathlib import Path

import pandas as pd
import streamlit as st

APP_DIR = Path(__file__).resolve().parent
KEY_COLUMNS = ("state_code", "county_code", "site_num", "parameter_code", "poc")


@st.cache_data(show_spinner=False)
def _read(path, modified_ns, size_bytes):
    if path.suffix == ".csv":
        return pd.read_csv(path, encoding="utf-8-sig", dtype="string",
                           keep_default_na=False, na_values=[""])
    return pd.read_parquet(path)


def load_view(view, required=()):
    root = Path(os.environ.get("AQ_DASHBOARD_DATA_DIR") or APP_DIR / "data").expanduser()
    paths = [root / f"{view}{suffix}" for suffix in (".csv", ".parquet")]
    paths = [path for path in paths if path.is_file()]
    if not paths:
        st.info(f"Chưa có dữ liệu cho trang này. Đang chờ export `{view}`.")
        return None
    if len(paths) > 1:
        st.error(f"Giữ một định dạng export cho `{view}` trong thư mục dữ liệu.")
        return None
    path = paths[0]
    try:
        info = path.stat()
        frame = _read(path, info.st_mtime_ns, info.st_size)
        mapping_path = os.environ.get("AQ_DASHBOARD_SCHEMA_FILE")
        if mapping_path:
            with Path(mapping_path).expanduser().open(encoding="utf-8-sig") as file:
                frame = frame.rename(columns=json.load(file).get(view, {}))
        if frame.columns.has_duplicates:
            raise ValueError("Trùng tên cột sau khi ánh xạ")
        missing = set(required) - set(frame.columns)
        if missing:
            raise ValueError("Thiếu các cột " + ", ".join(sorted(missing)))
        for column in KEY_COLUMNS:
            if column in frame:
                frame[column] = frame[column].astype("string")
    except (OSError, TypeError, AttributeError, ValueError) as error:
        st.error(f"Không đọc được `{path.name}`. {error}")
        return None
    if frame.empty:
        st.info(f"Export `{view}` đã có cấu trúc cột và hiện chưa có bản ghi.")
        return None
    return frame


def filter_values(frame, fields, prefix):
    for column, label in fields:
        if column in frame:
            options = sorted(frame[column].dropna().astype(str).unique())
            if options:
                selected = st.sidebar.multiselect(label, options, key=f"{prefix}_{column}")
                if selected:
                    frame = frame.loc[frame[column].astype("string").isin(selected)]
    return frame


def filter_dates(frame, start, end=None):
    first = pd.to_datetime(frame[start].astype("string").str[:10], format="%Y-%m-%d", errors="coerce").dt.date
    last = first if end is None else pd.to_datetime(
        frame[end].astype("string").str[:10], format="%Y-%m-%d", errors="coerce",
    ).dt.date
    if not first.notna().any() or not last.notna().any():
        return frame
    dates = st.sidebar.date_input("Khoảng ngày", (first.min(), max(first.max(), last.max())))
    if len(dates) != 2:
        return frame
    return frame.loc[first.le(dates[1]) & last.ge(dates[0])]
