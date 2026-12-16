"""Read local CSV, single-file Parquet, and Hive multipart Parquet exports."""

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


@st.cache_data(show_spinner=False)
def _read_parts(parts):
    return pd.concat(
        [pd.read_parquet(path) for path, _, _ in parts], ignore_index=True,
    )


def _data_root():
    return Path(os.environ.get("AQ_DASHBOARD_DATA_DIR") or APP_DIR / "data").expanduser()


def _view_sources(view):
    root = _data_root()
    paths = [root / f"{view}{suffix}" for suffix in (".csv", ".parquet")]
    paths = [path for path in paths if path.is_file()]
    partitioned = root / view
    if partitioned.is_dir():
        paths.append(partitioned)
    return paths


def has_view(view):
    return bool(_view_sources(view))


def _partition_path(view, partition):
    return _data_root().joinpath(view, *(f"{key}={value}" for key, value in partition))


def partition_values(view, key, partition=()):
    prefix = f"{key}="
    return sorted(
        path.name.removeprefix(prefix)
        for path in _partition_path(view, partition).glob(f"{prefix}*")
        if path.is_dir() and path.name != f"{prefix}__HIVE_DEFAULT_PARTITION__"
    )


def load_partition(view, fields, prefix, required, partition=()):
    for column, label in fields:
        choices = partition_values(view, column, partition)
        if not choices:
            st.info(f"Export `{view}` chưa có phân vùng cho {label.lower()}.")
            return None
        selected = st.sidebar.selectbox(label, choices, key=f"{prefix}_{column}")
        partition = (*partition, (column, selected))
    return load_view(view, required, partition=partition)


def load_view(view, required=(), *, partition=()):
    paths = [_partition_path(view, partition)] if partition else _view_sources(view)
    if not paths:
        st.info(f"Chưa có dữ liệu cho trang này. Đang chờ export `{view}`.")
        return None
    if len(paths) > 1:
        st.error(f"Giữ một định dạng export cho `{view}` trong thư mục dữ liệu.")
        return None
    path = paths[0]
    try:
        if path.is_dir():
            parts = []
            for part in sorted(path.iterdir()):
                if part.is_file() and part.suffix in {"", ".parquet"} and not part.name.startswith((".", "_")):
                    info = part.stat()
                    parts.append((part, info.st_mtime_ns, info.st_size))
            if not parts:
                raise ValueError("Thư mục export chưa có tệp Parquet")
            frame = _read_parts(tuple(parts))
        else:
            info = path.stat()
            frame = _read(path, info.st_mtime_ns, info.st_size)
        if partition:
            frame = frame.assign(**dict(partition))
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


def filter_values(frame, fields, prefix, formatters=None):
    """Apply sidebar filters while keeping source values unchanged."""
    formatters = formatters or {}
    for column, label in fields:
        if column in frame:
            options = sorted(frame[column].dropna().astype(str).unique())
            if options:
                labels = formatters.get(column, {})
                selected = st.sidebar.multiselect(
                    label,
                    options,
                    key=f"{prefix}_{column}",
                    placeholder="Tất cả",
                    format_func=lambda value, mapping=labels: mapping.get(str(value), str(value)),
                )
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
