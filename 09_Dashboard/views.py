import pandas as pd
import plotly.express as px
import pydeck as pdk
import streamlit as st

from airflow_status import show_latest_airflow
from data_access import filter_dates, filter_values, has_view, load_partition, load_view, partition_values

AREA = (("state_code", "Bang"), ("county_code", "Hạt"))
SITE = AREA + (("site_num", "Trạm"),)
SCOPE = (("scope", "Phạm vi dữ liệu"),)
TREND_COLUMNS = ("period_start", "granularity", "timezone", "parameter_code",
                 "units_of_measure", "mean", "min", "max", "count")
HIVE_TREND_COLUMNS = {
    "sample_count": "count", "mean_measurement": "mean",
    "min_measurement": "min", "max_measurement": "max",
}
GRAIN_LABELS = {"hour": "Giờ", "day": "Ngày", "month": "Tháng", "year": "Năm"}
PARAMETER_LABELS = {
    "42101": "CO – Cacbon monoxit (42101)",
    "42401": "SO₂ – Lưu huỳnh đioxit (42401)",
    "42602": "NO₂ – Nitơ đioxit (42602)",
    "44201": "O₃ – Ozone (44201)",
    "81102": "PM10 – Bụi mịn PM10 (81102)",
    "88101": "PM2.5 – Bụi mịn PM2.5 (88101)",
}
SEVERITY_LABELS = {
    "101-150 (USG - Internal)": "101–150 · Không tốt cho nhóm nhạy cảm (nhóm nội bộ)",
    "151-200 (Unhealthy - Internal)": "151–200 · Không tốt (nhóm nội bộ)",
    "201+ (Very Unhealthy/Hazardous - Internal)": "201+ · Rất không tốt/nguy hại (nhóm nội bộ)",
}
TEAL = "#007d75"

COLUMN_LABELS = {
    "scope": "Phạm vi", "year": "Năm", "year_month": "Tháng",
    "state_code": "Mã bang", "state_name": "Tên bang",
    "county_code": "Mã hạt", "county_name": "Tên hạt", "city_name": "Thành phố",
    "site_num": "Mã trạm", "site_key": "Khóa trạm", "local_site_name": "Tên trạm",
    "latitude": "Vĩ độ", "longitude": "Kinh độ", "elevation": "Độ cao",
    "datum": "Hệ quy chiếu", "land_use": "Mục đích sử dụng đất",
    "location_setting": "Loại khu vực", "site_established_date": "Ngày lập trạm",
    "site_closed_date": "Ngày đóng trạm", "scope_monitor_count": "Số thiết bị trong phạm vi",
    "scope_parameter_codes": "Mã thông số trong phạm vi", "poc": "Mã POC",
    "parameter_code": "Mã thông số", "parameter_name": "Tên thông số",
    "units_of_measure": "Đơn vị đo", "period_start": "Bắt đầu kỳ",
    "granularity": "Độ phân giải", "timezone": "Múi giờ", "active_sites": "Số trạm có mẫu",
    "count": "Số mẫu", "mean": "Trung bình", "min": "Nhỏ nhất", "max": "Lớn nhất",
    "station_count": "Số trạm", "record_count": "Số bản ghi",
    "parameter_count": "Số thông số", "valid_pct": "Tỷ lệ hợp lệ (%)",
    "total_catalog_sites": "Tổng số trạm trong danh mục",
    "active_hourly_sites": "Số trạm có dữ liệu theo giờ",
    "total_curated_hourly_rows": "Tổng số dòng theo giờ hợp lệ",
    "active_parameter_count": "Số thông số có dữ liệu theo giờ",
    "total_daily_aqi_rows": "Tổng số dòng AQI theo ngày",
    "hourly_date_min": "Ngày đầu của dữ liệu theo giờ",
    "hourly_date_max": "Ngày cuối của dữ liệu theo giờ",
    "aqi_date_min": "Ngày AQI đầu tiên", "aqi_date_max": "Ngày AQI cuối cùng",
    "total_input_rows": "Tổng số dòng đầu vào", "total_valid_rows": "Tổng số dòng hợp lệ",
    "total_reject_rows": "Tổng số dòng bị loại", "overall_valid_rate_pct": "Tỷ lệ hợp lệ chung (%)",
    "event_id": "Mã đợt AQI", "date_start": "Ngày bắt đầu", "date_end": "Ngày kết thúc",
    "start_year": "Năm bắt đầu", "duration_days": "Số ngày kéo dài",
    "max_aqi": "AQI cao nhất", "avg_aqi": "AQI trung bình",
    "max_category": "Phân loại tại ngày đỉnh", "severity_band": "Mức độ",
    "days_101_150": "Số ngày AQI 101–150", "days_151_200": "Số ngày AQI 151–200",
    "days_over_200": "Số ngày AQI trên 200", "peak_date": "Ngày đạt AQI cao nhất",
    "peak_defining_parameter": "Thông số xác định AQI đỉnh",
    "peak_defining_site": "Trạm xác định AQI đỉnh",
    "aqi_date": "Ngày đo AQI", "aqi": "Chỉ số AQI", "category": "Phân loại AQI",
    "defining_parameter": "Thông số xác định AQI", "defining_site": "Trạm xác định AQI",
    "number_of_sites_reporting": "Số trạm báo cáo",
    "file_name": "Tên tệp", "input_rows": "Số dòng đầu vào", "output_rows": "Số dòng đầu ra",
    "valid_rows": "Số dòng hợp lệ", "reject_rows": "Số dòng bị loại",
    "valid_rate_pct": "Tỷ lệ hợp lệ (%)", "duplicate_candidates": "Số dòng nghi trùng",
    "missing_by_column": "Số giá trị thiếu theo cột", "qualifier_counts": "Số lượng theo cờ chất lượng",
    "metric": "Chỉ tiêu", "event_timestamp": "Thời điểm ghi sự kiện",
    "timestamp": "Thời điểm ghi log", "run_id": "Mã lượt chạy", "job_id": "Mã công việc",
    "task_id": "Mã tác vụ", "component": "Thành phần", "status": "Trạng thái",
}


def _table(frame):
    if frame.empty:
        st.info("Không có bản ghi khớp bộ lọc.")
    else:
        st.dataframe(
            frame, hide_index=True,
            column_config={column: COLUMN_LABELS[column] for column in frame if column in COLUMN_LABELS},
        )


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


def _load_trend():
    frame = load_view("dashboard_trend")
    if frame is None:
        return None
    if set(TREND_COLUMNS).issubset(frame):
        return frame
    if {"year_month", "parameter_code", "units_of_measure", *HIVE_TREND_COLUMNS}.issubset(frame):
        return frame.rename(columns=HIVE_TREND_COLUMNS).assign(
            period_start=frame["year_month"].astype("string") + "-01",
            granularity="month",
            timezone="Giờ địa phương của trạm",
        )
    st.error("Export xu hướng thiếu cột thời gian, thông số, đơn vị hoặc thống kê.")
    return None


def overview():
    st.title("Tổng quan")
    frame = load_view("dashboard_kpi")
    if frame is None:
        return
    frame = filter_values(frame, SCOPE + (("year", "Năm"), ("parameter_code", "Thông số")), "kpi",
                          formatters={"parameter_code": PARAMETER_LABELS})
    metrics = {
        "station_count": "Số trạm", "record_count": "Số bản ghi",
        "parameter_count": "Số thông số", "valid_pct": "Tỷ lệ hợp lệ",
    }
    if "total_curated_hourly_rows" in frame:
        metrics = {
            "active_hourly_sites": "Trạm có dữ liệu hourly",
            "total_curated_hourly_rows": "Dòng hourly hợp lệ",
            "active_parameter_count": "Thông số hourly",
            "overall_valid_rate_pct": "Tỷ lệ hợp lệ",
        }
    if len(frame) == 1:
        row = frame.iloc[0]
        available = [column for column in metrics if column in frame and pd.notna(row[column])]
        if available:
            for slot, column in zip(st.columns(len(available)), available):
                value = pd.to_numeric(row[column], errors="coerce")
                if pd.notna(value):
                    is_rate = column in {"valid_pct", "overall_valid_rate_pct"}
                    slot.metric(metrics[column], f"{value:g}%" if is_rate else f"{int(value):,}")
        for start, end, label in (
            ("hourly_date_min", "hourly_date_max", "Hourly"),
            ("aqi_date_min", "aqi_date_max", "Daily AQI"),
            ("date_start", "date_end", "Khoảng dữ liệu"),
        ):
            if {start, end}.issubset(frame) and pd.notna(row[start]) and pd.notna(row[end]):
                st.caption(f"{label} · {row[start]} đến {row[end]}")
    _table(frame)
    st.subheader("Xu hướng tháng")
    monthly = _load_trend()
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
    if "scope_monitor_count" in frame:
        st.caption(
            "Danh mục trạm JDBC. Số monitor bên dưới phản ánh thiết bị thuộc 6 thông số trong phạm vi, "
            "không đồng nghĩa trạm đã có bản ghi Hourly."
        )
        scope_mode = st.radio(
            "Phạm vi trạm",
            ["Tất cả trạm", "Có monitor thuộc 6 thông số"],
            horizontal=True,
            key="map_station_scope",
        )
        if scope_mode == "Có monitor thuộc 6 thông số":
            monitor_count = pd.to_numeric(frame["scope_monitor_count"], errors="coerce").fillna(0)
            frame = frame.loc[monitor_count.gt(0)]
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
        count_col, coord_col = st.columns(2)
        count_col.metric("Trạm trong phạm vi lọc", f"{points['station'].nunique():,}")
        coord_col.metric("Vị trí có tọa độ hợp lệ", f"{len(unique_points):,}")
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
        frame = _pick(frame, column, label, prefix, PARAMETER_LABELS if column == "parameter_code" else None)
    if frame.empty:
        return frame
    if frame["granularity"].iat[0] in {"month", "year"}:
        start = pd.to_datetime(frame["period_start"], format="mixed", errors="coerce")
        offset = pd.offsets.MonthEnd(0) if frame["granularity"].iat[0] == "month" else pd.offsets.YearEnd(0)
        frame = filter_dates(frame.assign(_period_end=start + offset), "period_start", "_period_end")
        frame = frame.drop(columns="_period_end")
    else:
        frame = filter_dates(frame, "period_start")
    if frame.empty:
        st.info("Không có số liệu xu hướng trong khoảng ngày đã chọn.")
        return frame
    plot = frame.copy()
    plot["period_start"] = pd.to_datetime(plot["period_start"], format="mixed", errors="coerce")
    for column in ("min", "mean", "max", "count"):
        plot[column] = pd.to_numeric(plot[column], errors="coerce")
    if "parameter_name" in plot and {"state_code", "county_code"}.issubset(plot) and "site_num" not in plot:
        # Hive emits one row per county, period, parameter and unit.
        monthly = plot.assign(
            weighted=plot["mean"] * plot["count"], mean_samples=plot["count"].where(plot["mean"].notna()),
        ).groupby("period_start")
        plot = monthly.agg(min=("min", "min"), max=("max", "max"), count=("count", "sum"))
        plot["mean"] = monthly["weighted"].sum(min_count=1) / monthly["mean_samples"].sum(min_count=1)
        plot = plot.reset_index().assign(Chuỗi="Các hạt trong phạm vi lọc")
    else:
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
            labels={**COLUMN_LABELS, "period_start": f"Thời gian ({timezone})", statistic: str(unit)},
            color_discrete_sequence=[TEAL, *px.colors.qualitative.Safe],
        )
        st.plotly_chart(chart)
        st.caption("Số mẫu của từng kỳ hiển thị khi trỏ vào điểm dữ liệu.")
    return frame


def trend():
    st.title("Xu hướng")
    detail = "dashboard_trend_detail"
    grains = partition_values(detail, "granularity")
    if grains:
        choices = ["month"] + [grain for grain in ("hour", "day", "year") if grain in grains]
        grain = st.sidebar.selectbox("Độ phân giải", choices, key="trend_grain", format_func=GRAIN_LABELS.get)
        if grain == "month":
            frame = _load_trend()
        else:
            frame = load_partition(
                detail, (("year", "Năm"), ("parameter_code", "Mã thông số"), ("state_code", "Bang")),
                f"trend_{grain}", ("period_start", "county_code", "units_of_measure", *HIVE_TREND_COLUMNS),
                (("granularity", grain),),
            )
            if frame is not None:
                frame = frame.rename(columns=HIVE_TREND_COLUMNS).assign(timezone="Giờ địa phương của trạm")
    else:
        frame = _load_trend()
    if frame is None:
        return
    if "parameter_name" in frame:
        st.caption(
            "Biểu đồ theo thời gian địa phương. Khi có nhiều hạt, trung bình được tính theo số mẫu; "
            "bảng và CSV giữ số liệu từng hạt."
        )
    fields = SCOPE + (("year", "Năm"),) + SITE if not grains or grain == "month" else AREA[1:]
    frame = filter_values(frame, fields, "trend")
    if not grains:
        frame = _pick(frame, "granularity", "Độ phân giải", "trend", GRAIN_LABELS)
    frame = _trend_chart(frame, "trend")
    _download(frame, "xu_huong")
    _table(frame)


def aqi():
    st.title("AQI và sự kiện")
    st.caption("Daily AQI có độ phân giải hạt/ngày. Trạm xác định AQI là thuộc tính của ngày.")
    has_daily = has_view("dashboard_aqi_daily")
    mode = st.radio("Dữ liệu", ["Đợt AQI", "AQI theo ngày"], horizontal=True) if has_daily else "Đợt AQI"
    if not has_daily:
        st.info(
            "Gói export hiện tại chưa có dashboard_aqi_daily. Trang đang hiển thị các đợt AQI; "
            "muốn xem AQI từng ngày cần TV4 xuất bổ sung view theo hợp đồng dữ liệu."
        )
    if mode == "AQI theo ngày":
        frame = load_partition(
            "dashboard_aqi_daily", (("year", "Năm"),),
            "daily_aqi", ("state_code", "county_code", "aqi_date", "aqi"),
        )
        if frame is not None:
            frame = _pick(frame, "state_code", "Bang", "daily_aqi")
    else:
        frame = load_view("dashboard_aqi_events", ("state_code", "county_code"))
    if frame is None:
        return
    year_column = "start_year" if "start_year" in frame else "year"
    filters = AREA[1:] if mode == "AQI theo ngày" else (
        SCOPE + ((year_column, "Năm"),) + AREA + (("severity_band", "Mức độ"),)
    )
    frame = filter_values(
        frame, filters, "daily_aqi" if mode == "AQI theo ngày" else "aqi",
        formatters={"severity_band": SEVERITY_LABELS},
    )
    daily = {"aqi_date", "aqi"}.issubset(frame)
    events = {"date_start", "date_end", "duration_days", "max_aqi"}.issubset(frame)
    if not daily and not events:
        st.error("Export cần có các cột AQI theo ngày hoặc các cột khoảng sự kiện.")
        return
    use_daily = daily and (
         not events or (not has_daily and st.radio(
             "Dữ liệu", ["AQI theo ngày", "Đợt AQI"], horizontal=True,
         ) == "AQI theo ngày")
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
                labels=COLUMN_LABELS,
            ))
    else:
        frame = filter_dates(frame.loc[frame["date_start"].notna() & frame["date_end"].notna()],
                             "date_start", "date_end")
        if "severity_band" in frame and not frame.empty:
            counts = frame["severity_band"].value_counts().rename_axis("Mức độ").reset_index(name="Số đợt")
            if not counts.empty:
                counts["Mức độ"] = counts["Mức độ"].map(SEVERITY_LABELS).fillna(counts["Mức độ"])
                st.plotly_chart(px.bar(counts, x="Mức độ", y="Số đợt", color_discrete_sequence=[TEAL]))
                st.caption("Các ngưỡng 101–150, 151–200 và trên 200 là nhóm phân tích nội bộ của đồ án, không thay thế phân loại/cảnh báo chính thức của EPA.")
    _download(frame, "aqi")
    _table(frame)


def quality():
    st.title("Chất lượng dữ liệu")
    frame = load_view("dashboard_data_quality")
    if frame is None:
        return
    frame = filter_values(
        frame,
        SCOPE + (("year", "Năm"), ("parameter_code", "Thông số"),
                 ("file_name", "Tệp nguồn"), ("metric", "Chỉ tiêu")),
        "quality",
        formatters={"parameter_code": PARAMETER_LABELS},
    )
    if not frame.empty and {"input_rows", "valid_rows"}.issubset(frame.columns):
        input_rows = pd.to_numeric(frame["input_rows"], errors="coerce").fillna(0).sum()
        valid_rows = pd.to_numeric(frame["valid_rows"], errors="coerce").fillna(0).sum()
        reject_rows = (
            pd.to_numeric(frame["reject_rows"], errors="coerce").fillna(0).sum()
            if "reject_rows" in frame else 0
        )
        valid_rate = 100 * valid_rows / input_rows if input_rows else 0
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Tổng dòng đầu vào", f"{int(input_rows):,}")
        c2.metric("Dòng hợp lệ", f"{int(valid_rows):,}")
        c3.metric("Dòng bị loại", f"{int(reject_rows):,}")
        c4.metric("Tỷ lệ hợp lệ", f"{valid_rate:.2f}%")
    st.caption("Mã EPA được giữ nguyên trong dữ liệu và CSV để đối chiếu với nguồn.")
    detail_columns = [column for column in ("missing_by_column", "qualifier_counts") if column in frame]
    _table(frame.drop(columns=detail_columns))
    if detail_columns:
        with st.expander("Chi tiết giá trị thiếu và qualifier theo tệp"):
            detail_view = [column for column in ("file_name", "year", "parameter_code", *detail_columns)
                           if column in frame]
            _table(frame[detail_view])


def pipeline():
    st.title("Trạng thái pipeline")
    show_latest_airflow()
    st.subheader("Sự kiện đã xuất từ Hive")
    frame = load_view("dashboard_pipeline_status", ("run_id", "status"))
    if frame is None:
        return
    if {"event_timestamp", "component", "job_id"}.issubset(frame):
        timestamp, job_label, log = "event_timestamp", "job_id", "message"
        st.caption("Sự kiện vận hành đã xuất từ Hive. Xem Airflow Grid để theo dõi tác vụ hiện tại.")
    elif {"timestamp", "task_id"}.issubset(frame):
        timestamp, job_label, log = "timestamp", "task_id", "log_excerpt"
    else:
        st.error("Export trạng thái thiếu thời điểm hoặc mã công việc.")
        return
    frame = filter_values(frame, SCOPE + (("component", "Thành phần"), ("status", "Trạng thái")), "pipeline")
    ordered = frame.assign(
        _at=pd.to_datetime(frame[timestamp], format="mixed", errors="coerce", utc=True)
    ).sort_values("_at", ascending=False, na_position="last")
    runs = ordered["run_id"].dropna().astype(str).unique()
    if not len(runs):
        st.info("Không có lượt chạy trong phạm vi lọc.")
        return
    selected = st.selectbox("Lượt chạy", runs)
    rows = ordered.loc[ordered["run_id"].eq(selected)].drop(columns="_at")
    _table(rows.drop(columns=log, errors="ignore"))
    if log in rows:
        logs = rows.loc[rows[log].notna(), [job_label, log]]
        with st.expander("Trích đoạn log"):
            for job, message in logs.itertuples(index=False, name=None):
                st.text(job)
                st.code(str(message), language="text")
