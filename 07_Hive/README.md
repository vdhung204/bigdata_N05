# 07_Hive — Hive Analytics & Dashboard Data Layer (TV4)

Thư mục này chứa toàn bộ mã nguồn HiveQL, script nạp/xuất, kiểm chứng và hợp đồng dữ liệu đầu ra cho TV5 (Dashboard), bám sát [DATA_CONTRACT.md](../00_Docs/DATA_CONTRACT.md) và hướng dẫn TV4.

## Trạng thái sẵn sàng (10/12/2026)

| Hạng mục | Đầu vào | Trạng thái |
|---|---|---|
| Dimension & Daily AQI (`dim_site`, `dim_monitor`, `fact_daily_summary`, `aqi_attention_events`) | `TV4_JDBC_DATA.zip` (`/air_quality/jdbc/*.csv`) từ TV2 | **Chạy được ngay** |
| Dashboard Views phần bản đồ & AQI (`dashboard_station_map`, `dashboard_aqi_events`) | Bảng JDBC/AQI ở trên | **Chạy được ngay** |
| Hourly Curated & Quality (`fact_hourly_measurement`, `agg_hourly_by_site`, `agg_monthly_by_area`, `data_quality_summary`) | `/air_quality/curated/measurements/`, `/air_quality/output/pig/quality_summary/`, `/air_quality/logs/flume/` từ TV3 | **Chờ TV3 chốt format & bàn giao** |
| Dashboard Views còn lại (`dashboard_kpi`, `dashboard_trend`, `dashboard_data_quality`, `dashboard_pipeline_status`) | Bảng Curated, Quality & Flume logs | **Chờ TV3 bàn giao** |

## Cấu trúc thư mục

```text
07_Hive/
├── README.md
├── DASHBOARD_DATA_CONTRACT.md      # Đặc tả 6 view bàn giao TV4 -> TV5
├── ddl/
│   └── 01_create_tables.hql        # Staging + Core + Analytical + Dashboard tables
├── queries/
│   ├── 02_trend_analysis.hql       # Nạp agg_hourly_by_site, agg_monthly_by_area + truy vấn xu hướng
│   ├── 03_spatial_analysis.hql     # Phân tích không gian theo bang/hạt/trạm
│   ├── 04_aqi_events.hql           # Nạp aqi_attention_events (chuỗi ngày AQI >= 101) + đối chiếu mẫu
│   ├── 05_data_quality.hql         # Nạp data_quality_summary từ Pig quality_summary
│   └── 06_dashboard_views.hql      # Tạo/nạp 6 bảng & view dashboard_* và export HDFS
└── scripts/
    ├── load_jdbc_to_hdfs.sh        # Giải nén TV4_JDBC_DATA.zip, kiểm SHA256SUMS, put lên /air_quality/jdbc/
    ├── run_jdbc_aqi.sh             # Chạy phần Hive không phụ thuộc TV3 (JDBC + AQI + 2 view đầu)
    ├── run_hive.sh                 # Entrypoint đầy đủ cho Airflow (hỗ trợ AQ_RUN_ID, ghi log spool)
    └── verify_aqi_local.py         # Kiểm chứng độc lập số dòng JDBC & đối chiếu sự kiện AQI từ CSV nguồn
```

## Chạy ngay phần JDBC + Daily AQI (trước khi có TV3)

Chạy trong Ubuntu/WSL2 sau khi đã cài Java 8, Hadoop 3.3.6, Hive 4.0.1 (+ Tez 0.10.4 nếu dùng Tez) và tải `TV4_JDBC_DATA.zip`:

```bash
# 1. Nạp 3 CSV JDBC lên HDFS (chỉ chạy lần đầu)
bash 07_Hive/scripts/load_jdbc_to_hdfs.sh /duong/dan/TV4_JDBC_DATA.zip

# 2. Chạy DDL JDBC, nạp dim_site/dim_monitor/fact_daily_summary, tính aqi_attention_events và xuất 2 view đầu
bash 07_Hive/scripts/run_jdbc_aqi.sh

# 3. Đối chiếu độc lập số dòng và 5 sự kiện AQI mẫu với CSV nguồn
python3 07_Hive/scripts/verify_aqi_local.py --input-dir "$HOME/n05_jdbc_input"
```

## Tích hợp mẫu PM2.5 năm 2020 từ TV3

Đọc [bàn giao TV3](../10_Evidence/TV3/HIVE_HANDOFF_TV4.md) để kiểm tra các đường dẫn curated, quality và log. Hive đọc CSV curated 23 cột, lấy năm và mã chất từ partition. Trên máy tích hợp, đặt `HIVE_BEELINE_URL` theo HiveServer2 và chạy từ thư mục gốc repo:

```bash
bash 07_Hive/scripts/run_hive.sh
mkdir -p 10_Evidence/TV4/tv3_sample
beeline -u "$HIVE_BEELINE_URL" --force=false -f 07_Hive/queries/07_verify_tv3_sample.hql \
    > 10_Evidence/TV4/tv3_sample/hive_checks.log 2>&1
beeline -u "$HIVE_BEELINE_URL" --force=false --silent=true --showHeader=true --outputformat=tsv2 \
    -f 07_Hive/queries/08_verify_aqi_events.hql > 10_Evidence/TV4/tv3_sample/hive_aqi_events.tsv
python3 07_Hive/scripts/verify_aqi_local.py --input-dir "$HOME/n05_jdbc_input" \
    --hive-events 10_Evidence/TV4/tv3_sample/hive_aqi_events.tsv
```

Truy vấn nghiệm thu đối chiếu số dòng curated và fact, kiểm tra kiểu dữ liệu, ba bảng JDBC, báo cáo chất lượng, log Pig đúng lần bàn giao và sáu bảng Parquet. Script Python đối chiếu mã đợt, khoảng ngày, số ngày theo ngưỡng AQI và thông tin ngày đỉnh cho từng đợt trong dữ liệu xuất từ Hive.
