import streamlit as st

from views import aqi, overview, pipeline, quality, station_map, trend

st.set_page_config(page_title="Quan trắc không khí · EPA AQS", layout="wide")
st.sidebar.header("EPA AQS")
st.sidebar.caption("Quan trắc chất lượng không khí")

navigation = st.navigation(
    [
        st.Page(overview, title="Tổng quan", default=True),
        st.Page(station_map, title="Bản đồ trạm", url_path="ban-do"),
        st.Page(trend, title="Xu hướng", url_path="xu-huong"),
        st.Page(aqi, title="AQI và sự kiện", url_path="aqi"),
        st.Page(quality, title="Chất lượng dữ liệu", url_path="chat-luong"),
        st.Page(pipeline, title="Trạng thái pipeline", url_path="pipeline"),
    ]
)
navigation.run()
