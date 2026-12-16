# Dữ liệu thử nghiệm đất liền và biển đảo Việt Nam, tháng 12/2025

Các lệnh dùng Bash trên Ubuntu hoặc [Windows qua WSL2](../../../windows.md#wsl2). Trong Ubuntu, chạy `sudo apt install unzip poppler-utils proj-bin librsvg2-bin`. Nếu chỉ xem kết quả trực tiếp trên Windows, kiểm tra mã bằng [Get-FileHash](../../../windows.md#powershell) với `docs/land-sea.sha256`, sau đó dùng **Extract All** vào thư mục trống để mở CSV trong `clean/high_pm25_episodes_csv`.

Tải `land-sea-2025-12.zip` từ [bản phát hành dữ liệu](https://github.com/tieumy205/bigdata-basic/releases/tag/data-2020-2025) vào gốc dự án. Tệp này chứa đầu vào, mặt nạ, thống kê và kết quả riêng của tháng 12/2025. Chạy từ gốc dự án khi chưa có dữ liệu mẫu.

```sh
sha256sum -c docs/land-sea.sha256
dataset=docs/data/experiments/land-sea-2025-12
unzip -n land-sea-2025-12.zip -d "$dataset"
(cd "$dataset" && sha256sum -c checksums.sha256)
```

Khung tải theo tâm ô là **4,25–24,00°B, 101,75–118,25°Đ**, bước lưới 0,25°, gồm 80 vĩ độ và 67 kinh độ. Khung này bao ngoài khung hành chính 04°30′–23°30′B, 102–118°Đ do Bộ Ngoại giao công bố, có thêm một hàng hoặc cột lưới ở mỗi cạnh (riêng phía bắc chừa hai hàng). Nó bao phủ đất liền, đảo ven bờ, Hoàng Sa và Trường Sa, đồng thời có các ô biển và đất liền lân cận. Đây là dữ liệu theo khung chữ nhật, chưa lọc bằng mặt nạ ranh giới biển đảo.

- `raw/geos_cf/2025-12/` chứa các tệp DODS của NASA GEOS-CF v1, trường `pm25_rh35_gcc`.
- `raw/era5/2025-12/` chứa tệp HDF5 từ NSF NCAR ERA5, gồm nhiệt độ 2 m, điểm sương 2 m, hai thành phần gió 10 m và độ cao lớp biên.
- `summary.json` thống kê PM2.5. Các vùng quanh Hoàng Sa và Trường Sa trong JSON là các hộp tọa độ lấy mẫu.
- `checksums.sha256` kiểm tra các tệp từ thư mục này bằng `sha256sum -c checksums.sha256`.

[Phạm vi bản đồ hành chính Việt Nam](https://vnconsulate-pakse.mofa.gov.vn/vi/tin-chi-tiet/chi-tiet/thong-tin-co-ban-ve-viet-nam-63014-1516.html)

## Kiểm tra độ phủ biển đảo

`island-coverage.json` ghi kết quả đối chiếu 5.774 cặp tọa độ trích từ Danh mục địa danh ban hành kèm Thông tư 33/2024/TT-BTNMT. Tất cả đều nằm trong khung tải. Tọa độ địa danh VN-2000 được dùng xấp xỉ để kiểm tra độ phủ và chọn tâm ô 0,25° gần nhất. Số PM2.5 của các đảo ví dụ là trung bình mô hình của ô đại diện trong 744 giờ.

[Nguồn Danh mục địa danh](https://mae.gov.vn/noidung/Lists/VBQPPL/Attachments/514/1_DanhMuc_TT_DiaDanh_BanHanh.pdf)

## Chạy lại bộ lọc và pipeline

Trước khi dựng lại mặt nạ hoặc bản đồ, chuẩn bị [thư mục reference của lưới gốc](../../README.md#bản-đồ). Nếu chỉ chạy Spark bằng mặt nạ đi kèm ZIP, bỏ qua lệnh dựng mặt nạ và lệnh dựng bản đồ.

Chạy từ gốc repo. Cần `pdftotext`, `cs2cs` (PROJ), `rsvg-convert`, Java và môi trường Python đã cài của dự án. Tải PDF danh mục ở liên kết trên vào đường dẫn `/tmp/vn-island-gazetteer.pdf`.

```bash
dataset=docs/data/experiments/land-sea-2025-12
.venv/bin/python scripts/data/build_vn_mask.py \
  --gazetteer /tmp/vn-island-gazetteer.pdf \
  --era5 "$dataset/raw/era5/2025-12/era5_sfc_2025_12.h5" \
  --out "$dataset/reference/vn_grid_mask.csv"

.venv/bin/python -m pm25_pipeline.cli --months 2025-12 \
  --raw-geos-dir "$dataset/raw/geos_cf" --raw-era5-dir "$dataset/raw/era5" \
  --vn-mask-path "$dataset/reference/vn_grid_mask.csv" \
  --output-root "$dataset/clean-replay" --spark-master 'local[4]' --shuffle-partitions 16

.venv/bin/python scripts/report/build_maps.py --sample-mask "$dataset/reference/vn_grid_mask.csv"
```

Hợp của 453 ô gốc và 420 ô đại diện cho 5.774 tọa độ có 814 ô, do 59 ô xuất hiện ở cả hai tập. Các ô bổ sung dùng nhãn vùng riêng. Tên tỉnh để trống ở các ô này vì một ô có thể chứa nhiều địa danh. EPSG:4756 được chuyển sang EPSG:4326 bằng PROJ và dùng xấp xỉ ngoài khơi.

Lượt đã chạy lưu tại `clean/`. Đầu ra gồm 605.616 dòng giờ, 2.652 đợt và báo cáo kiểm toán. `clean/metrics/scope_summary.json` tổng hợp riêng các ô mặt nạ gốc và ô bổ sung. Bộ lọc theo điểm đại diện xác định các vị trí lấy mẫu trên biển. Thống kê cho toàn bộ vùng biển cần dữ liệu đa giác ranh giới.

## Minh chứng Spark UI trên máy thực nghiệm

Thư mục `evidence/` chỉ lưu trên máy thực nghiệm và không nằm trong ZIP dữ liệu.

Lượt chạy lại có event log (`local-1797246408371`, Spark `local[4]`) khớp đầu ra và kiểm toán của lượt gốc. Ảnh tab Executors, ảnh tab Stages và nhật ký CLI lưu trong `evidence/`. Tab Executors ghi driver có 4 lõi, hoàn thành 209 task và 0 task thất bại.

Trong `evidence/`, `run_report_ui.json` là báo cáo lượt chụp UI. Hai bảng Parquet và CSV của lượt này trùng với `clean/` sau khi sắp xếp bản ghi. `offshore-pilot.json` là thống kê của khung thử nhỏ hơn. Có thể lấy lại 3.530.280 giá trị bụi theo ô và giờ từ `raw/geos_cf/` bằng cách giữ các tâm ô từ 6 đến 24°B và từ 102 đến 118°Đ, kể cả hai biên.
