# Dữ liệu đồ án

Các lệnh bên dưới dùng Bash trên Linux hoặc [Ubuntu trong WSL2](../windows.md#wsl2). Nếu dùng Windows trực tiếp, xem [kiểm tra SHA-256 và đọc Parquet bằng PowerShell](../windows.md#powershell).

## Chọn bộ dữ liệu

| Kỳ UTC | Thư mục đầu ra | Ô | Dòng theo giờ | Đợt bụi cao |
| --- | --- | ---: | ---: | ---: |
| 01/2020 đến 12/2025, báo cáo chính | `clean/` | 453 | 23.831.424 | 78.584 |
| 01/2023 đến 12/2025, đối chiếu cụm | `archive/clean-2023-2025/` | 453 | 11.915.712 | 38.990 |
| 12/2025, mở rộng biển đảo | [experiments/land-sea-2025-12/](experiments/land-sea-2025-12/README.md) trong thư mục `clean/` riêng | 814 | 605.616 | 2.652 |

Mỗi dòng ứng với một ô và một giờ. Một đợt gồm ít nhất 12 giờ liên tiếp có PM2.5 từ 100 µg/m³ trở lên tại cùng ô. Mẫu biển đảo dùng các điểm đại diện và có phần giao với lưới chính. Không cộng mẫu này vào số liệu 72 tháng.

## Bố cục trên máy

- `raw/geos_cf/` chứa 144 tệp DODS và `raw/era5/` chứa 72 tệp HDF5. Mỗi nguồn có 99.481.728 bản ghi trên 1.891 ô và 52.608 giờ. Hai kỳ 36 và 72 tháng dùng chung đầu vào và mặt nạ `reference/vn_grid_mask.csv`.
- `clean/` chứa bảng giờ Parquet phân vùng theo năm và tháng, bảng đợt Parquet và CSV, cùng kết quả kiểm toán và đo cụm trong `metrics/`.
- `archive/benchmark-logs/` lưu nhật ký đo cục bộ 72 tháng. Dùng `pandas_utc.json` để đối chiếu. Lượt `pandas.json` chưa xử lý đúng các bản ghi lệch tháng UTC và không khớp Spark.
- `experiments/land-sea-2025-12/` có `raw/`, `reference/`, `clean/` và `evidence/` riêng. Ảnh Spark UI và nhật ký nằm trong `evidence/`.

Các nhật ký giữ nguyên đường dẫn tại thời điểm chạy. Trong lần đo 72 tháng, `archive/raw/`, `archive/reference/` và `result/` nay tương ứng với `raw/`, `reference/` và `clean/`.

[Bản phát hành 2020-2025](https://github.com/tieumy205/bigdata-basic/releases/tag/data-2020-2025) gồm đầu vào `bigdata-basic-data.zip`, bảng sạch `bigdata-basic-clean.zip` và mẫu riêng `land-sea-2025-12.zip`. Khi giải nén theo [README dự án](../../README.md), hai tệp đầu tạo bộ 72 tháng tại `docs/data/replay-input/`. Đường dẫn trong cấu hình của báo cáo kiểm toán đóng gói được chuyển thành đường dẫn tương đối. Bộ 36 tháng không cần ZIP hoặc Release riêng: dùng `--months` chọn giai đoạn 01/2023–12/2025 từ đầu vào 72 tháng theo [README](../../README.md#chạy-toàn-kỳ), ghi kết quả vào `docs/data/reference-36m`. Khi đo cụm, dùng thư mục kết quả này làm `--local-clean`.

## Kiểm toán từ gốc dự án

Các lệnh sau dùng bố cục trên máy và chỉ in tóm tắt.

```sh
uv run python scripts/report/audit.py --summary-only
uv run python scripts/report/audit.py --summary-only --clean-dir docs/data/archive/clean-2023-2025
sample=docs/data/experiments/land-sea-2025-12
uv run python scripts/report/audit.py --summary-only --clean-dir "$sample/clean" --mask "$sample/reference/vn_grid_mask.csv"
(cd "$sample" && sha256sum -c checksums.sha256)
```

## Bản đồ

Công cụ dựng bản đồ đọc mặt nạ trong `docs/data/reference` và hai bảng Parquet trong `docs/data/clean`. Nếu đã giải nén theo [README](../../README.md), dùng các liên kết sau trong Bash trên Ubuntu hoặc WSL2 từ gốc dự án. Bỏ qua nếu các thư mục đích đã có dữ liệu chính 72 tháng.

```bash
(
  set -e
  cd docs/data
  src=replay-input
  test -f "$src/reference/vn_adm1.geojson"
  test -f "$src/reference/vn_grid_mask.csv"
  mkdir -p clean
  ln -sT "$src/reference" reference
  for table in hourly_pm25_weather high_pm25_episodes
  do
    name="$table.parquet"
    test -d "$src/clean/$name"
    ln -sT "../$src/clean/$name" "clean/$name"
  done
)
```

Các liên kết giữ nguyên `clean/metrics` của kho. Nếu báo `File exists`, kiểm tra đích bằng `ls -ld docs/data/reference docs/data/clean/*.parquet` trước khi tiếp tục. Chỉ dùng các liên kết này để đọc. Khi chạy pipeline, luôn chọn thư mục đầu ra riêng như `docs/data/demo` để tránh ghi vào dữ liệu đối chiếu.

Tiếp tục với [lệnh dựng bản đồ](../../README.md#kiểm-toán-và-dựng-hình). Khi chỉ dựng bản đồ biển đảo, chỉ cần liên kết `reference` từ ZIP đầu vào, bỏ qua vòng lặp tạo liên kết Parquet.

## Dữ liệu đầu vào

| Thành phần | Nguồn công khai | Độ phân giải & Định dạng thô (`raw/`) | Vai trò & Biến vật lý gốc |
| --- | --- | --- | --- |
| **PM2.5 (`pm25_rh35_gcc`)** | **NASA GEOS-CF v1** (`chm_tavg_1hr_g1440x721_v1` qua OPeNDAP DAP2) | Lưới `0,25° × 0,25°`, trung bình giờ (`:30` UTC), tệp nhị phân XDR `.dods` (`144` tệp, hai phần mỗi tháng) | Nồng độ khối lượng PM2.5 bề mặt ở độ ẩm 35% (`µg/m³`, giá trị mô hình ước tính; sentinel thiếu `1.0E15`). |
| **Khí tượng (5 biến vật lý gốc)** | **Copernicus ERA5** (kho chuẩn hóa `NSF-NCAR Curated ERA5 e5.oper.an.sfc` trên AWS Open Data) | Lưới `0,25° × 0,25°`, theo giờ (`:00` UTC), tệp HDF5/NetCDF4 nén `.h5` (`72` tệp tháng) | `VAR_2T` (nhiệt độ 2m, `K`), `VAR_2D` (điểm sương 2m, `K`), `VAR_10U` & `VAR_10V` (vector gió đông/bắc 10m, `m/s`), `BLH` (độ cao lớp biên khí quyển, `m`). |
| **Mặt nạ ranh giới tĩnh** | **geoBoundaries VNM ADM1** (`reference/vn_grid_mask.csv`) | `1.891` tâm ô lưới trong khung `8,5°-23,5°B, 102,0°-109,5°Đ` | Xác định **453 ô lưới (`24,0%`)** nằm trong đất liền Việt Nam (phủ **63/63 tỉnh/thành đất liền**), loại bỏ `1.438` ô biển và nước lân cận. |

> **Lưu ý học thuật:** Giá trị PM2.5 từ NASA GEOS-CF v1 là nồng độ ước tính từ mô hình đồng hóa hóa học khí quyển, không phải số đo trực tiếp từ trạm mặt đất. Trong khâu `Storage -> Processing` (`src/`), PySpark tự động chuyển đổi `K -> °C`, tính độ ẩm tương đối `RH (%)` theo công thức WMO August-Roche-Magnus từ `(T, Td)`, tổng hợp vector gió `(u10, v10)` thành tốc độ gió (`m/s`) và hướng gió khí tượng (`0..360°`), đồng thời bảo toàn độ cao lớp biên `BLH (m)` để đánh giá hiện tượng nghịch nhiệt giữ bụi.

## Nguồn và điều khoản phân phối

- PM2.5 từ [NASA GMAO GEOS-CF](https://gmao.gsfc.nasa.gov/gmao-products/geos-cf/).
- Contains modified Copernicus Climate Change Service information 2020-2025. Neither the European Commission nor ECMWF is responsible for any use that may be made of the Copernicus information or data it contains. Nguồn [NSF NCAR Curated ERA5](https://registry.opendata.aws/nsf-ncar-era5/) và [điều khoản dữ liệu UCAR](https://www.ucar.edu/terms-of-use/data).
- Ranh giới từ [geoBoundaries gbOpen VNM ADM1](https://www.geoboundaries.org/api), Runfola và cộng sự (2020), [DOI 10.1371/journal.pone.0231866](https://doi.org/10.1371/journal.pone.0231866).
