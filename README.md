# PM2.5 và khí tượng Việt Nam

PySpark ghép dữ liệu bụi NASA GEOS-CF với khí tượng ERA5 theo ô lưới và giờ UTC.
Mỗi đợt bụi cao gồm ít nhất 12 giờ liên tiếp có PM2.5 từ 100 µg/m³ trở lên tại cùng ô.

**Chạy thử tháng 01/2025** để xem Spark xử lý 453 ô và kiểm tra kết quả ngay trên máy.
Bản thử dùng CPU, không cần Docker.

[Hướng dẫn chạy cụm](deploy/spark-cluster/README.md) ·
[Cấu trúc dữ liệu](docs/data/README.md) ·
[Báo cáo](docs/report/outline.md)

## Chọn hệ điều hành

- **[Windows với WSL2](docs/windows.md#wsl2)** để chạy PySpark, xem Spark UI và dựng bản đồ trong Ubuntu.
- **[Windows với PowerShell](docs/windows.md#powershell)** để kiểm tra ZIP và đọc bảng sạch. Có hướng dẫn thử Spark trực tiếp, chưa kiểm thử trên Windows.
- **[Linux](#linux)** để chạy các lệnh Bash bên dưới. Môi trường đã kiểm thử là Ubuntu 24.04 x86-64.

## Linux

### 1. Cài môi trường

Tải [mã nguồn](https://github.com/tieumy205/bigdata-basic) bằng **Code > Download ZIP** và giải nén, hoặc dùng Git.
Mở Bash trong thư mục có `pyproject.toml`. Nếu dùng WSL2, thực hiện toàn bộ các bước dưới đây trong Ubuntu.

Trên Ubuntu 24.04, cài JDK 21 và công cụ tải dữ liệu nếu máy chưa có.

```bash
sudo apt update
sudo apt install openjdk-21-jdk \
  curl unzip ca-certificates
```

Cài [uv theo hướng dẫn của Astral](https://docs.astral.sh/uv/getting-started/installation/) nếu chưa có. Mở lại terminal sau khi cài hoặc nạp PATH cho phiên hiện tại.

```bash
curl -LsSf \
  https://astral.sh/uv/install.sh \
  | sh
export PATH=~/.local/bin:"$PATH"
```

Lệnh dưới tạo môi trường Python 3.12 và cài các phiên bản trong `uv.lock`, gồm PySpark 4.3.0.

```sh
java -version
uv --version
uv sync --locked --python 3.12
```

### 2. Lấy dữ liệu

Tải **bigdata-basic-data.zip** từ [bản phát hành 2020-2025](https://github.com/tieumy205/bigdata-basic/releases/tag/data-2020-2025)
và đặt cạnh `README.md`. Chọn tệp dữ liệu trong **Assets**. Kho công khai, tải qua trình duyệt không cần đăng nhập.

[Tải trực tiếp ZIP đầu vào 72 tháng](https://github.com/tieumy205/bigdata-basic/releases/download/data-2020-2025/bigdata-basic-data.zip).
Chừa khoảng 4 GB cho đầu vào và ZIP, hoặc 7 GB nếu tải cả kết quả sạch. Dung lượng này chưa gồm môi trường Python và đầu ra của lần chạy mới.

<details>
<summary>Tải bằng GitHub CLI nếu đã clone kho</summary>

```sh
gh auth status
gh release download \
  data-2020-2025 \
  -p bigdata-basic-data.zip
```

</details>

Kiểm tra [SHA-256 của bản phát hành](docs/data-2020-2025.sha256).
Chỉ giải nén khi kết quả là `OK`. Nếu mã không khớp, kiểm tra lại kỳ của bản phát hành trước khi tải lại.

```sh
sha256sum -c \
  docs/data-2020-2025.sha256
```

```sh
uv run --locked python \
  scripts/data/unpack_data.py \
  --data-dir docs/data/replay-input
```

Chỉ cần giải nén một lần. Nếu đã có `raw/` và `reference/` ngay trong `docs/data/`,
bỏ qua mục này và đặt `data=docs/data` ở bước tiếp theo.

### 3. Chạy thử và xem tiến độ

```sh
data=docs/data/replay-input
uv run --locked python \
  -m pm25_pipeline.cli \
  --input-root "$data" \
  --output-root docs/data/demo \
  --spark-master 'local[4]' \
  --months 2025-01
```

**Mở đường dẫn Spark UI in trong terminal ngay khi Spark khởi động.**
Trên cùng máy thường dùng được [localhost:4040](http://localhost:4040).
Nếu cổng này bận, dùng cổng Spark in ra. Giao diện đóng khi chương trình kết thúc.

1. **[1/4] Chuẩn bị nguồn và mặt nạ.** Mở **Jobs** để xem các công việc đang chạy.
2. **[2/4] Lọc, ghép và ghi bảng giờ.** Mở **Stages** để xem số task hoàn thành và lượng dữ liệu shuffle.
3. **[3/4] Tìm đợt bụi cao.** Spark đọc lại bảng giờ và ghi các đợt ra Parquet và CSV.
4. **[4/4] Kiểm toán.** Đợi dòng `PIPELINE COMPLETED SUCCESSFULLY` và đối chiếu số liệu bên dưới.

<details>
<summary>Xem ảnh Spark UI của thí nghiệm cụm 36 tháng</summary>

![Tiến độ task và shuffle trong tab Stages](docs/report/assets/standalone-36m-stages.png)

![Ba executor của cụm Standalone](docs/report/assets/standalone-36m-executors.png)

Chế độ `local[4]` chỉ có driver với bốn luồng.
Khi chạy [cụm Docker Compose](deploy/spark-cluster/README.md), xem [Master](http://localhost:18080)
và mở lại ứng dụng đã kết thúc trên [History Server](http://localhost:18081).

</details>

### 4. Kiểm tra kết quả

Chạy riêng tháng 01/2025 cho **337.032 dòng giờ và 2.164 đợt**.
Mở `docs/data/demo/` để xem các tệp sau.

- `high_pm25_episodes_csv/` chứa tệp CSV có thể mở bằng Excel.
- `hourly_pm25_weather.parquet/` chứa bảng giờ theo năm và tháng.
- `high_pm25_episodes.parquet/` chứa bảng đợt.
- `metrics/run_report.json` ghi độ phủ, số dòng và thời gian từng chặng.

```sh
uv run --locked python \
  scripts/report/audit.py \
  --clean-dir docs/data/demo \
  --summary-only --top-n 3
```

> Chạy lại sẽ ghi đè các bảng trong thư mục đầu ra đã chọn.
> Giữ riêng `docs/data/clean/` để bảo toàn kết quả chính.

## Chạy toàn kỳ

Từ gốc dự án, dùng cùng bộ đầu vào 72 tháng đã giải nén tại `docs/data/replay-input`.
Không cần ZIP riêng cho giai đoạn 2023–2025. Luôn ghi mỗi kỳ vào một thư mục đầu ra riêng.

### Chạy 72 tháng (01/2020–12/2025)

```bash
uv run --locked python -m pm25_pipeline.cli \
  --input-root docs/data/replay-input \
  --output-root docs/data/reference-72m \
  --spark-master 'local[4]'
```

Kỳ vọng **23.831.424 dòng giờ và 78.584 đợt**.

### Chạy 36 tháng (01/2023–12/2025) từ bộ 72 tháng

Các lệnh sau dùng **Bash**, chạy tuần tự trong cùng cửa sổ:

```bash
periods=()
for year in 2023 2024 2025; do
  for month in {01..12}; do
    periods+=("$year-$month")
  done
done
uv run --locked python -m pm25_pipeline.cli \
  --input-root docs/data/replay-input \
  --output-root docs/data/reference-36m \
  --spark-master 'local[4]' \
  --months "${periods[@]}"
```

`--months` chọn đúng 36 tháng từ đầu vào 72 tháng; không cần sao chép hay đổi tên ZIP.
Kỳ vọng **11.915.712 dòng giờ và 38.990 đợt**.
Kết quả tại `docs/data/reference-36m` gồm hai bảng Parquet, CSV và `metrics/run_report.json`.
Dùng chính thư mục này làm `--local-clean` khi [chạy thực nghiệm cụm 36 tháng](deploy/spark-cluster/README.md).
Không dùng bảng sạch 72 tháng thay cho bảng đối chiếu 36 tháng của `benchmark.py`.

Để kiểm toán tóm tắt kết quả vừa chạy:

```bash
uv run --locked python scripts/report/audit.py \
  --clean-dir docs/data/reference-36m --summary-only --top-n 3
```

Các số dòng và số đợt là mốc đối chiếu; thời gian chạy phụ thuộc cấu hình máy.
Lệnh pipeline ghi đè dữ liệu trong thư mục đầu ra được chọn.

<details>
<summary>Tải kết quả sạch 72 tháng để đối chiếu mà không cần chạy lại Spark</summary>

Tải [**bigdata-basic-clean.zip**](https://github.com/tieumy205/bigdata-basic/releases/download/data-2020-2025/bigdata-basic-clean.zip) từ cùng bản phát hành 2020-2025 và đặt tại gốc dự án.
Kiểm tra mã SHA-256 rồi giải nén vào cùng thư mục với đầu vào.

```sh
sha256sum -c docs/clean-72m.sha256
uv run --locked python \
  scripts/data/unpack_data.py \
  bigdata-basic-clean.zip \
  --data-dir docs/data/replay-input
```

Kết quả được đặt tại `docs/data/replay-input/clean` và bao phủ 72 tháng. Đây là bộ đối chiếu có sẵn, khác với `docs/data/reference-36m` hoặc `docs/data/reference-72m` do bạn tự chạy ở trên. Công cụ giải nén sẽ từ chối ghi đè thư mục dữ liệu đã tồn tại.

</details>

<details>
<summary>Tạo đầu vào 72 tháng từ nguồn công khai</summary>

Các lệnh này cần truy cập dịch vụ nguồn và ghi vào `docs/data/`.
Chạy trong bản sao chưa có dữ liệu rồi dùng `--input-root docs/data`.

```sh
uv run --locked python \
  scripts/data/build_vn_mask.py
uv run --locked python \
  scripts/data/download_pm25.py \
  --start-month 2020-01 \
  --end-month 2025-12
uv run --locked python \
  scripts/data/download_weather.py \
  --start-month 2020-01 \
  --end-month 2025-12
```

</details>

## Kiểm toán và dựng hình

<details>
<summary>Kiểm toán sâu, kiểm thử và dựng bản đồ trên Linux hoặc WSL2</summary>

Sau khi giải nén cả hai ZIP 72 tháng, chạy trong Bash để kiểm toán bảng sạch.

```sh
data=docs/data/replay-input
mask=$data/reference
uv run --locked python \
  scripts/report/audit.py \
  --clean-dir "$data/clean" \
  --mask "$mask/vn_grid_mask.csv" \
  --trace-raw "$data/raw"
```

Đổi `--clean-dir` để kiểm toán kết quả vừa tạo. Bỏ `--trace-raw` nếu chỉ có bảng sạch và mặt nạ.
Kết quả nằm trong `metrics/audit/` của thư mục đã chọn.
Mặc định NumPy kiểm tra 12 tổ hợp ngưỡng và thời lượng. Thêm `--spark-sweep` để đối chiếu bằng Spark.

Chạy kiểm thử tự động bằng lệnh sau.

```sh
uv run --locked --extra dev \
  python -m pytest -q
```

Để dựng bản đồ chính trên Ubuntu, cài công cụ sau và chuẩn bị [hai thư mục dữ liệu cho bản đồ](docs/data/README.md#bản-đồ). Nếu chỉ đọc báo cáo, có thể dùng các hình đã có trong kho.

```bash
sudo apt install librsvg2-bin \
  poppler-utils proj-bin
```

```sh
uv run --locked python \
  scripts/report/build_maps.py
```

Bộ mở rộng [**land-sea-2025-12.zip**](https://github.com/tieumy205/bigdata-basic/releases/download/data-2020-2025/land-sea-2025-12.zip) được phát hành riêng trong cùng Release. Kiểm tra bằng `sha256sum -c docs/land-sea.sha256`.

Xem [thử nghiệm biển đảo tháng 12/2025](docs/data/experiments/land-sea-2025-12/README.md)
để dựng mặt nạ mở rộng từ PDF với `pdftotext` và `cs2cs`.

</details>

## Khi gặp lỗi trên Linux hoặc WSL2

- Nếu Java không khởi động, kiểm tra `java -version` và `javac -version` đều báo 21. Nếu đã đặt `JAVA_HOME`, kiểm tra `"$JAVA_HOME/bin/java" -version`.
- Nếu thiếu tệp, chạy `pwd` và `ls docs/data/replay-input`. Đầu vào cần `raw` và `reference`. Chỉ có `clean` nghĩa là bạn mới giải nén kết quả.
- Nếu Spark UI đã đóng, xem `docs/data/demo/metrics/run_report.json`. Khi chạy lại, mở UI ngay sau khi terminal in địa chỉ.

## Tài liệu kỹ thuật

- [Mã xử lý](src/pm25_pipeline/) và [các công cụ](scripts/)
- [Nhật ký tối ưu Spark](docs/spark-tuning.md)
- [Phép đo cục bộ trong Phụ lục C](archive/benchmarks/README.md)
