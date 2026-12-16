# Đề cương đồ án bụi mịn PM2.5 tại Việt Nam

**Chủ đề:** Bụi mịn PM2.5 và điều kiện khí tượng tại Việt Nam (giai đoạn 01/01/2023 – 31/12/2025, 36 tháng).

**Tên đề tài làm việc:** Xử lý dữ liệu PM2.5 và thời tiết theo giờ để nhận diện các đợt ô nhiễm kéo dài tại Việt Nam.

## Phạm vi và kiến trúc dữ liệu đã chốt

- **Nhánh pipeline:** **Storage → Processing** (trong mô hình 7 giai đoạn của [pipeline.json](pipeline.json)).
- **Phạm vi không gian & thời gian:** Toàn bộ Việt Nam, đủ **36 tháng** từ `01/01/2023` đến hết `31/12/2025` (`26.304` giờ) cho cả PM2.5 và khí tượng ([data/README.md](../data/README.md)).
- **Cặp nguồn dữ liệu lưới `0,25° × theo giờ` (~99,5 triệu bản ghi thô):**
  - **PM2.5:** **NASA GEOS-CF v1** (`pm25_rh35_gcc`, tệp nhị phân OPeNDAP DAP2 XDR `.dods`, `49.740.864` bản ghi, mốc `:30` UTC, chiều vĩ độ Nam → Bắc `8,5°..23,5°B`).
  - **Khí tượng:** **Copernicus ERA5** (`NSF-NCAR Curated ERA5 e5.oper.an.sfc` trên AWS S3, tệp HDF5 `.h5`, `49.740.864` bản ghi × 5 biến vật lý gốc: `VAR_2T [K]`, `VAR_2D [K]`, `VAR_10U [m/s]`, `VAR_10V [m/s]`, `BLH [m]`, mốc `:00` UTC, chiều vĩ độ Bắc → Nam `23,5°..8,5°B`).
  - **Mặt nạ lãnh thổ tĩnh:** `geoBoundaries VNM ADM1` ánh xạ `1.891` tâm lưới khung chữ nhật sang **453 ô lưới đất liền Việt Nam (`24,0%`)**, phủ đủ **63/63 tỉnh/thành đất liền** thuộc 6 vùng kinh tế – xã hội.
- **Sản phẩm đầu ra của `src/` (tại `docs/data/clean/`):**
  1. **Bảng dữ liệu theo giờ (`hourly_pm25_weather.parquet`):** `11.915.712` dòng phân vùng theo `year, month`, khóa `(grid_id, hour_utc)`, giữ đầy đủ giờ thiếu (`is_missing_pm25`, `is_missing_weather`), quy đổi `K → °C`, tính `RH (%)` theo công thức WMO Magnus, tính tốc độ/hướng gió từ vector `(u10, v10)` và giữ độ cao lớp biên `blh_m`.
  2. **Bảng các đợt bụi cao (`high_pm25_episodes.parquet` & `.csv`):** Tổng hợp bằng Spark Window functions các chuỗi giờ liên tiếp có `pm25_ugm3 >= ngưỡng` và `duration_hours >= số giờ tối thiểu`, kèm nhiệt độ, gió, độ ẩm, độ cao lớp biên `BLH` đồng thời và cờ `touch_missing_boundary`.
  3. **Báo cáo chất lượng & hiệu năng (`metrics/run_report.json`):** Đối chiếu trước/sau lọc Tầng 2, tỷ lệ phủ dữ liệu, khoảng thiếu dài nhất và thời gian xử lý từng chặng.

## Kiến trúc mã nguồn và nguyên tắc ranh giới

Để vừa đảm bảo tính độc lập khi chạy thử nghiệm ([team.json](team.json)), vừa giữ đúng ranh giới bắt đầu/kết thúc của giai đoạn **Storage → Processing** ([required.json](required.json)), mã nguồn Python được tách bạch giữa `src/` và `scripts/`:

```text
bigdata-basic/
├── src/                        # [PHẦN CHUYÊN] 100% Storage → Processing (PySpark + Arrow)
│   └── pm25_pipeline/
│       ├── config.py           # Đường dẫn Storage, ngưỡng đợt bụi, cấu hình Spark
│       ├── schemas.py          # Hợp đồng dữ liệu (Data Contract) đầu vào & đầu ra
│       ├── readers.py          # Đọc song song nhị phân .dods & HDF5 .h5 qua PyArrow mapInArrow
│       ├── transforms.py       # Đổi K→°C, Magnus RH%, vector gió, lọc mask VN (Tầng 2 Broadcast Join)
│       ├── joiner.py           # Lập trục giờ đầy đủ & ghép PM2.5 + khí tượng
│       ├── episodes.py         # Tổng hợp các đợt PM2.5 cao liên tiếp (Spark Window)
│       ├── quality.py          # Thống kê trước/sau xử lý, độ phủ, thời gian chạy
│       └── cli.py              # Entrypoint chạy Spark job từ raw/ → clean/
│
├── scripts/                    # [PHẦN PHỤ TRỢ - NGOÀI RANH GIỚI]
│   ├── data/                   # Giải nén, tải dữ liệu và dựng mặt nạ
│   ├── cluster/                # Thí nghiệm Spark Standalone, MinIO và Pandas
│   └── report/                 # Kiểm toán và dựng bản đồ
├── archive/benchmarks/         # Benchmark cục bộ của Phụ lục C
│
├── tests/                      # Kiểm thử tính đúng trên bộ mẫu nhỏ tính tay
│   ├── test_pipeline.py
│   └── test_scripts.py
└── docs/
    ├── data/
    │   ├── raw/                # Ranh giới ĐẦU VÀO của src/ (Storage thô)
    │   ├── reference/          # Bảng tham chiếu tĩnh (vn_adm1.geojson, vn_grid_mask.csv)
    │   └── clean/              # Ranh giới ĐẦU RA của src/ (Bảng giờ, Bảng đợt bụi, Metrics)
    ├── ssot/
    └── report/
```

### Nguyên tắc phân vai bắt buộc

1. **`src/` giữ trọn vẹn phạm vi `Storage → Processing`:**
   - **Không gọi API / Internet** bên trong `src/`. Mọi job trong `src/` giả định dữ liệu thô đã nằm sẵn tại `docs/data/raw/`.
   - Chứa toàn bộ logic xử lý phân tán bằng PySpark + Apache Arrow: giải mã nhị phân XDR `.dods` và HDF5 `.h5`, đồng bộ chiều vĩ độ ngược nhau giữa hai nguồn (`8,5→23,5` vs `23,5→8,5`), biến đổi công thức vật lý khí tượng, **cắt lưới Tầng 2 bằng Broadcast Join**, ghép trục giờ đầy đủ và tìm đợt bụi cao bằng Spark Window.
   - Khi đo thời gian xử lý và khả năng mở rộng (scale), **chỉ đo trên `src/`** (từ `raw/` sang `clean/`).

2. **`scripts/` đóng vai công cụ phụ trợ ngoài ranh giới:**
   - Giả lập khâu thượng nguồn (`Sources → Ingestion → Storage`) để nhóm tự chủ dữ liệu đầu vào khi chạy độc lập.
   - **Cắt lưới Tầng 1 (khung chữ nhật Bounding Box)** đặt tại `scripts/data/download_*.py`: lưu **nguyên trạng** các biến vật lý gốc của vùng khung bao Việt Nam vào `docs/data/raw/`.

[Yêu cầu bắt buộc của học phần](required.json) · [Hồ sơ cần nộp](submission.json)
