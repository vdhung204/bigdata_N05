import pandas as pd
import plotly.express as px
import pydeck as pdk
import streamlit as st

from data_access import filter_dates, filter_values, load_view

AREA = (("state_code", "Bang"), ("county_code", "Hạt"))
SITE = AREA + (("site_num", "Trạm"),)
SCOPE = (("scope", "Phạm vi dữ liệu"),)
TREND_COLUMNS = ("period_start", "granularity", "timezone", "parameter_code",
                 "units_of_measure", "mean", "min", "max", "count")
GRAIN_LABELS = {"hour": "Giờ", "day": "Ngày", "month": "Tháng", "year": "Năm"}
TEAL = "#007d75"


def _table(frame):
    if frame.empty:
        st.info("Không có bản ghi khớp bộ lọc.")
    else:
        st.dataframe(frame, hide_index=True)


def _download(frame, name):
    if not frame.empty:
        st.download_button(
            "Tải CSV theo bộ lọc", frame.to_csv(index=False).encode("utf-8-sig"),
            file_name=f"{name}.csv", mime="text/csv",
        )


def _pick(frame, column, label, prefix, labels=None):
    options = sorted(frame[column].dropna().astype(str).unique())
    if not options:
        st.warning(f"Export thiếu giá trị cho {label.lower()}.")
        return frame.iloc[0:0]
    selected = st.sidebar.selectbox(
        label, options, key=f"{prefix}_{column}",
        format_func=lambda option: (labels or {}).get(option, option),
    )
    return frame.loc[frame[column].astype("string").eq(selected)]


def overview():
    st.title("Tổng quan")
    frame = load_view("dashboard_kpi")
    if frame is None:
        return
    frame = filter_values(frame, SCOPE + (("year", "Năm"), ("parameter_code", "Thông số")), "kpi")
    metrics = {
        "station_count": "Số trạm", "record_count": "Số bản ghi",
        "parameter_count": "Số thông số", "valid_pct": "Tỷ lệ hợp lệ",
    }
    if len(frame) == 1:
        row = frame.iloc[0]
        available = [column for column in metrics if column in frame and pd.notna(row[column])]
        if available:
            for slot, column in zip(st.columns(len(available)), available):
                suffix = "%" if column == "valid_pct" else ""
                slot.metric(metrics[column], f"{row[column]}{suffix}")
        if {"date_start", "date_end"}.issubset(frame):
            st.caption(f"Khoảng dữ liệu: {row['date_start']} đến {row['date_end']}.")
    _table(frame)
    st.subheader("Xu hướng tháng")
    monthly = load_view("dashboard_trend", TREND_COLUMNS)
    if monthly is None:
        return
    monthly = monthly.loc[monthly["granularity"].eq("month")]
    for column in ("scope", "year", "parameter_code"):
        if column in frame and column in monthly:
            monthly = monthly.loc[monthly[column].astype("string").isin(frame[column].astype("string"))]
    _trend_chart(monthly, "overview")


def station_map():
    st.title("Bản đồ trạm")
    frame = load_view(
        "dashboard_station_map", ("state_code", "county_code", "site_num", "latitude", "longitude")
    )
    if frame is None:
        return
    frame = filter_values(frame, SCOPE + SITE, "map")
    lat = pd.to_numeric(frame["latitude"], errors="coerce")
    lon = pd.to_numeric(frame["longitude"], errors="coerce")
    valid = lat.between(-90, 90) & lon.between(-180, 180)
    points = frame.loc[valid].assign(latitude=lat[valid], longitude=lon[valid]).copy()
    if points.empty:
        st.info("Không có trạm có tọa độ hợp lệ trong phạm vi lọc.")
    else:
        points["station"] = points[["state_code", "county_code", "site_num"]].fillna("").agg("-".join, axis=1)
        if "local_site_name" in points:
            points["station"] = points["station"] + " · " + points["local_site_name"].fillna("")
        map_columns = ["longitude", "latitude", "station"]
        unique_points = points[map_columns].drop_duplicates()
        st.caption(f"{len(unique_points):,} vị trí trạm có tọa độ hợp lệ.")
        st.pydeck_chart(pdk.Deck(
            layers=[pdk.Layer(
                "ScatterplotLayer", unique_points, get_position="[longitude, latitude]",
                get_fill_color=[0, 125, 117, 180], get_radius=3500, radius_min_pixels=4, pickable=True,
            )],
            initial_view_state=pdk.ViewState(
                longitude=float(unique_points["longitude"].median()),
                latitude=float(unique_points["latitude"].median()),
                zoom=4 if len(unique_points) > 1 else 8,
            ),
            tooltip={"text": "{station}\n{latitude}, {longitude}"},
        ))
    _table(frame)


def _trend_chart(frame, prefix):
    if frame.empty:
        st.info("Không có số liệu xu hướng trong phạm vi lọc.")
        return frame
    for column, label in (("parameter_code", "Thông số"), ("units_of_measure", "Đơn vị"),
                          ("timezone", "Múi giờ")):
        frame = _pick(frame, column, label, prefix)
    if frame.empty:
        return frame
    frame = filter_dates(frame, "period_start")
    if frame.empty:
        st.info("Không có số liệu xu hướng trong khoảng ngày đã chọn.")
        return frame
    plot = frame.copy()
    plot["period_start"] = pd.to_datetime(plot["period_start"], format="mixed", errors="coerce")
    for column in ("min", "mean", "max", "count"):
        plot[column] = pd.to_numeric(plot[column], errors="coerce")
    dimensions = [column for column, _ in SCOPE + SITE if column in plot]
    if "poc" in plot:
        dimensions.append("poc")
    plot["Chuỗi"] = (
        plot[dimensions].astype("string").fillna("—").agg(" / ".join, axis=1)
        if dimensions else "Toàn phạm vi"
    )
    plot = plot.dropna(subset=["period_start"]).sort_values("period_start")
    unit = frame["units_of_measure"].iloc[0]
    timezone = frame["timezone"].iloc[0]
    statistic = st.selectbox(
        "Phép tổng hợp", ["mean", "min", "max"], key=f"{prefix}_stat",
        format_func={"mean": "Trung bình", "min": "Nhỏ nhất", "max": "Lớn nhất"}.get,
    )
    if plot.empty or plot[statistic].isna().all():
        st.info("Không có giá trị hợp lệ để vẽ biểu đồ.")
    else:
        chart = px.line(
            plot, x="period_start", y=statistic, color="Chuỗi", markers=True,
            hover_data=["min", "mean", "max", "count"],
            labels={"period_start": f"Thời gian ({timezone})", statistic: str(unit), "count": "Số mẫu"},
            color_discrete_sequence=[TEAL, *px.colors.qualitative.Safe],
        )
        st.plotly_chart(chart)
        st.caption("Số mẫu của từng kỳ hiển thị khi trỏ vào điểm dữ liệu.")
    return frame


def trend():
    st.title("Xu hướng")
    frame = load_view("dashboard_trend", TREND_COLUMNS)
    if frame is None:
        return
    frame = filter_values(frame, SCOPE + (("year", "Năm"),) + SITE, "trend")
    frame = _pick(frame, "granularity", "Độ phân giải", "trend", GRAIN_LABELS)
    frame = _trend_chart(frame, "trend")
    _download(frame, "xu_huong")
    _table(frame)


def aqi():
    st.title("AQI và sự kiện")
    st.caption("Daily AQI có độ phân giải hạt/ngày. Trạm xác định AQI là thuộc tính của ngày.")
    frame = load_view("dashboard_aqi_events", ("state_code", "county_code"))
    if frame is None:
        return
    frame = filter_values(frame, SCOPE + (("year", "Năm"),) + AREA, "aqi")
    daily = {"aqi_date", "aqi"}.issubset(frame)
    events = {"date_start", "date_end", "duration_days", "max_aqi"}.issubset(frame)
    if not daily and not events:
        st.error("Export cần có các cột AQI theo ngày hoặc các cột khoảng sự kiện.")
        return
    use_daily = daily and (
        not events or st.radio("Dữ liệu", ["AQI theo ngày", "Đợt AQI"], horizontal=True) == "AQI theo ngày"
    )
    if use_daily:
        frame = filter_dates(frame.loc[frame["aqi_date"].notna()], "aqi_date")
        plot = frame.assign(
            aqi=pd.to_numeric(frame["aqi"], errors="coerce"),
            aqi_date=pd.to_datetime(frame["aqi_date"], format="%Y-%m-%d", errors="coerce"),
            **{"Hạt": frame["state_code"].astype("string") + "-" + frame["county_code"].astype("string")},
        ).dropna(subset=["aqi", "aqi_date"])
        if not plot.empty:
            hover = [column for column in ("category", "number_of_sites_reporting", "defining_site") if column in plot]
            st.plotly_chart(px.scatter(
                plot, x="aqi_date", y="aqi", color="Hạt", hover_data=hover,
                labels={"aqi_date": "Ngày", "aqi": "Chỉ số AQI"},
            ))
    else:
        frame = filter_dates(frame.loc[frame["date_start"].notna() & frame["date_end"].notna()],
                             "date_start", "date_end")
    _download(frame, "aqi")
    _table(frame)


def quality():
    st.title("Chất lượng dữ liệu")
    frame = load_view("dashboard_data_quality")
    if frame is None:
        return
    frame = filter_values(frame, SCOPE + (("year", "Năm"), ("parameter_code", "Thông số"),
                                          ("metric", "Chỉ tiêu")), "quality")
    _table(frame)


def pipeline():
    st.title("Trạng thái pipeline")
    frame = load_view("dashboard_pipeline_status", ("run_id", "task_id", "status", "timestamp"))
    if frame is None:
        return
    frame = filter_values(frame, SCOPE, "pipeline")
    ordered = frame.assign(
        _at=pd.to_datetime(frame["timestamp"], format="mixed", errors="coerce", utc=True)
    ).sort_values("_at", ascending=False, na_position="last")
    runs = ordered["run_id"].dropna().astype(str).unique()
    if not len(runs):
        st.info("Không có lượt chạy trong phạm vi lọc.")
        return
    selected = st.selectbox("Lượt chạy", runs)
    rows = ordered.loc[ordered["run_id"].eq(selected)].drop(columns="_at")
    _table(rows.drop(columns="log_excerpt", errors="ignore"))
    if "log_excerpt" in rows:
        logs = rows.loc[rows["log_excerpt"].notna(), ["task_id", "log_excerpt"]]
        with st.expander("Trích đoạn log"):
            for entry in logs.itertuples(index=False):
                st.text(entry.task_id)
                st.code(str(entry.log_excerpt), language="text")
