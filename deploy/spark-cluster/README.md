# Cụm Spark Standalone giả lập trên một máy

Các worker chạy executor JVM riêng, mỗi worker có một lõi Spark và hạn mức CPU bằng một lõi. Driver ở client mode. Worker đọc DODS/HDF5 từ MinIO qua giao diện fsspec với backend S3 của PyArrow. Spark SQL dùng S3A khi đọc mặt nạ CSV và đọc/ghi Parquet, CSV. Event log trên volume dùng chung phục vụ History Server. Thư mục raw của host chỉ được mount vào job upload.

## Windows

Dùng [Ubuntu trên WSL2](../../docs/windows.md#wsl2) cho các bước dưới đây. Tạo môi trường Python 3.12 **trong Ubuntu**. Dockerfile lấy các gói Linux từ `.venv/lib/python3.12/site-packages`. Môi trường tạo bằng PowerShell có cấu trúc và thư viện khác.

1. Cài [Docker Desktop cho Windows với WSL2](https://docs.docker.com/desktop/features/wsl/). Chọn Linux containers và bật **Use the WSL 2 based engine**.
2. Vào **Settings > Resources > WSL Integration**, bật Ubuntu đang chứa dự án, rồi chọn **Apply & restart**. Dùng một Docker Engine duy nhất, tránh cài đồng thời Docker Engine riêng trong bản Ubuntu này.
3. Mở Bash trong Ubuntu, kiểm tra `docker version` có cả Client và Server. Xem RAM cấp cho Docker bằng `docker info`. Tổng các giới hạn container khi đo là 10.880 MiB, chưa tính phần dành cho hệ điều hành và Docker.
4. Tiếp tục phần chuẩn bị bên dưới. Sau khi khởi động, mở [Master](http://localhost:18080) và [History Server](http://localhost:18081) trên Windows. Nếu Master chưa có worker, script benchmark sẽ khởi động worker khi bắt đầu đo.

Hướng dẫn Docker Desktop chưa được kiểm thử trên Windows. Để chạy các thí nghiệm S, M và F, xem điều kiện cgroup ở cuối trang.

## Chuẩn bị

Dùng Bash trên Ubuntu x86-64 hoặc WSL2, từ gốc dự án. Trên Linux cài [Docker Engine và Compose](https://docs.docker.com/engine/install/ubuntu/). Compose cần hỗ trợ `additional_contexts`.
Hoàn thành [bước cài môi trường](../../README.md#linux) và giải nén `bigdata-basic-data.zip`
từ [Release 2020–2025](https://github.com/tieumy205/bigdata-basic/releases/tag/data-2020-2025)
vào `docs/data/replay-input`.

- **36 tháng (mặc định):** làm theo [lệnh chọn 01/2023–12/2025 từ bộ 72 tháng](../../README.md#chạy-toàn-kỳ)
  để tạo `docs/data/reference-36m`. Không cần tải ZIP 36 tháng riêng.
- **72 tháng:** tự chạy toàn kỳ để tạo `docs/data/reference-72m`, hoặc giải nén
  `bigdata-basic-clean.zip` để có `docs/data/replay-input/clean`.
- Trước khi đo, `local_clean` phải có Parquet và `metrics/run_report.json` **đúng kỳ**.
  `benchmark.py --months 36` không chấp nhận trực tiếp bảng sạch 72 tháng.

Giữ nguyên cửa sổ Bash trong suốt quá trình. Chừa dung lượng cho chín bộ đầu ra trong MinIO, image, JAR và event log. Kiểm tra `curl`, `openssl`, `sha1sum` trước khi tải JAR.

```bash
months=36
dataset=docs/data/replay-input
local_clean=docs/data/reference-36m
export PM25_DATA_DIR="$PWD/$dataset"
docker compose version
for path in raw/geos_cf raw/era5 reference/vn_grid_mask.csv
do
  test -e "$dataset/$path" || { echo "Thiếu $dataset/$path"; exit 1; }
done
for path in metrics/run_report.json hourly_pm25_weather.parquet high_pm25_episodes.parquet; do
  test -e "$local_clean/$path" || { echo "Thiếu $local_clean/$path; hãy chuẩn bị bảng sạch đúng kỳ"; exit 1; }
done
```

Để đo 72 tháng, đặt `months=72` và `local_clean=docs/data/reference-72m` (hoặc `docs/data/replay-input/clean` nếu dùng ZIP bảng sạch) trước khi chạy khối kiểm tra trên. Giữ `dataset=docs/data/replay-input` cho cả hai kỳ. Upload dùng `--months "$months"` để chỉ lấy các tháng tương ứng.

Nếu thấy thông báo thiếu dữ liệu, kiểm tra lại đường dẫn trước khi tiếp tục. Chạy lại bước build sau khi thay đổi mã nguồn.

```sh
cd deploy/spark-cluster
mkdir -p state/events
test -f .env || (umask 077 && echo "MINIO_PASSWORD=$(openssl rand -hex 24)" > .env)
sh fetch-jars.sh
docker compose build spark-master
docker compose up -d minio spark-master spark-history
until curl -fsS http://127.0.0.1:19000/minio/health/ready; do sleep 1; done
docker compose run --rm init-buckets
docker compose run --rm init-buckets python /app/upload_raw.py --months "$months"
cd ../..
```

Hadoop bên trong PySpark 4.3.0 là 3.5.0. Dependency compile của hadoop-aws 3.5.0 dùng AWS SDK Java **v2** bundle 2.35.4. Image dùng provider thông tin xác thực qua biến môi trường. Bộ đọc Python sử dụng S3FileSystem của PyArrow qua ArrowFSWrapper của fsspec, tận dụng thư viện đã khóa trong môi trường dự án.

## Đo lại

```sh
. deploy/spark-cluster/.env
export AWS_ACCESS_KEY_ID=pm25local AWS_SECRET_ACCESS_KEY="$MINIO_PASSWORD"
export MINIO_ENDPOINT=127.0.0.1:19000
.venv/bin/python scripts/cluster/benchmark.py --months "$months" \
  --local-clean "$local_clean"
```

Nếu dùng bố cục của máy thực nghiệm, trỏ `PM25_DATA_DIR` tới thư mục tuyệt đối của `docs/data` trước khi upload và dùng `--local-clean docs/data/archive/clean-2023-2025` để đo 36 tháng. Mỗi lần đo dùng prefix riêng trong bucket clean-cluster và tệp JSON mới trong docs/data/clean/metrics. Thứ tự 1–2–3, 2–3–1, 3–1–2. Master phải đăng ký đủ worker trước từng lượt. Đồng hồ pipeline bắt đầu sau khi tạo SparkSession, kết thúc sau kiểm toán, loại chi phí khởi động container và upload. Các lượt dùng lại cache hệ điều hành. SD là độ lệch chuẩn mẫu. Với 36 tháng, mỗi lượt phải đạt 11.915.712 dòng giờ và 38.990 đợt. Trung bình PM2.5 trên Parquet local phải khớp đến ngưỡng sai số tuyệt đối 1e-10. JSON dùng số chưa làm tròn và ghi số task thành công theo executor, shuffle đọc cục bộ/cộng dồn từ xa, shuffle ghi và spill. Khi thử 72 tháng, kỳ vọng 23.831.424 dòng, 78.584 đợt.

Driver và worker dùng chung image. Hạn mức RAM gồm 512 MiB cho master, 768 MiB cho History Server, 640 MiB cho MinIO, 1.664 MiB cho driver và 2.432 MiB mỗi worker. Tổng tối đa khi đo là 10.880 MiB. Job khởi tạo/upload chạy riêng trước benchmark. Các cổng giao diện chỉ bind loopback. Master ở cổng 18080 và History Server ở 18081.

Để chụp hai tab từ lượt ba worker đã được xác minh, dùng Node với Playwright và Chromium có sẵn. Nếu cần, đặt NODE_PATH tới thư mục node_modules và CHROMIUM_PATH tới binary Chromium đã cài.

```sh
node deploy/spark-cluster/capture-ui.cjs docs/data/clean/metrics/standalone_36m_20261214T064654Z.json
```

Thay tên JSON trong lệnh chụp khi dùng lượt đo mới. [JSON của chín lượt 2023–2025](../../docs/data/clean/metrics/standalone_36m_20261214T064654Z.json) ghi ứng dụng, prefix S3, thời gian và kết quả kiểm tra từng lượt.

## Dừng cụm

```sh
cd deploy/spark-cluster
docker compose down
```

Lệnh này giữ dữ liệu MinIO trong named volume và giữ event log trong state/events. Để chủ động xóa kho MinIO của thí nghiệm, dùng docker compose down -v. Tệp JSON đo và ảnh báo cáo nằm ngoài volume.

## Thí nghiệm theo kích thước, trần bộ nhớ và mất worker

Các lệnh sau chỉ dành cho máy Linux có Docker Engine dùng systemd và cgroup v2. Script đọc trực tiếp `/sys/fs/cgroup/system.slice/docker-<id>.scope/memory.peak` trên máy chạy Python. Docker Desktop có thể đặt các tệp này trong máy ảo khác. Nếu Ubuntu trong WSL2 không nhìn thấy bộ đếm của container, hãy dùng `benchmark.py` cho phép đo 1, 2, 3 worker và chuyển các thí nghiệm S, M, F sang máy Linux phù hợp.

Dùng bộ 36 tháng đã upload. Từ gốc repo, nạp các biến môi trường như ở phần Đo lại. Chạy từng lệnh và giữ máy rảnh cho đến khi kết thúc. Các lệnh dùng biến `local_clean=docs/data/reference-36m` của bước chuẩn bị 36 tháng; upload đầu vào với `months=36` trước khi chạy S, M và F.

```sh
.venv/bin/python scripts/cluster/experiments.py --experiment scale \
  --local-clean "$local_clean"
.venv/bin/python scripts/cluster/experiments.py --experiment memory \
  --local-clean "$local_clean"
# Chạy riêng sau hai thí nghiệm trên nếu cần thử mất worker
.venv/bin/python scripts/cluster/experiments.py --experiment failure \
  --local-clean "$local_clean"
```

Mỗi lượt tạo lại các container của dự án, kể cả MinIO, để có cgroup mới. Named volume giữ nguyên dữ liệu. Runner chỉ dọn prefix scratch của đúng thí nghiệm. Lúc chạy Pandas, chỉ có MinIO và container Pandas (một lõi). Spark dùng master, driver và ba worker (mỗi executor một lõi). History Server dừng suốt phép đo. Số CPU không áp quota được biểu diễn bằng null. Tổng hạn mức tính toán là driver cộng ba worker, hoặc một container Pandas. MinIO (640 MiB) và master (512 MiB) được ghi riêng. Không lấy tổng các đỉnh cgroup làm đỉnh đồng thời của cả hệ thống.

Trong M, với trần B tính bằng MiB, mỗi worker có W = floor(B × 2432 / 8960) MiB; driver có D = B − 3W MiB. Heap executor bằng floor(W × 1152 / 2432), bộ nhớ Standalone quảng bá bằng floor(W × 1408 / 2432); heap driver bằng floor(D × 1024 / 1664), tất cả tính bằng MiB. Giữ nguyên tỷ lệ tại mọi trần và áp cùng hạn mức RAM + swap như RAM cho container tính toán. Trong S, dùng D = 1664, W = 2432 và Pandas 8192 MiB. Cấu hình CPU giữa hai công cụ khác nhau.

Đồng hồ so sánh bắt đầu từ khởi tạo bộ đọc/mặt nạ đến ghi xong bảng đợt (Parquet và CSV), gồm bảng giờ trên MinIO. Loại khởi tạo tiến trình/phiên. Spark ghi kiểm toán riêng; Pandas không có chặng này. Thông lượng dùng tổng số dòng PM2.5 và thời tiết trước lọc. Độ dốc hồi quy tuyến tính có hệ số chặn, đơn vị giây/triệu dòng thô. Dữ liệu đối chiếu lấy từ Parquet local đúng các tháng tính lùi từ 12/2025. Khi một đợt cắt qua đầu kỳ, chỉ đếm nếu phần nằm trong kỳ còn ít nhất 12 giờ. Sai lệch số dòng, số đợt hoặc sai số PM2.5 trên 1e-10 làm dừng thí nghiệm.

Dự trù vài giờ cho 30 lượt S và 24 lượt M; một lượt timeout ở 30 phút. Số lượt, thứ tự, thời gian, phép đối chiếu, cấu hình image, cgroup và lỗi nằm trong standalone_scale_*.json hoặc standalone_memory_*.json. Thí nghiệm mất worker, nếu chạy, ghi tệp standalone_failure_*.json riêng.

Trong lần chạy tháng 12/2026, S mất khoảng 52 phút, M khoảng 62 phút kể cả gián đoạn khởi tạo. Dự trù thêm 15–25 phút cho ba lượt F. Có thể tiếp tục bằng cách thêm `--resume đường/dẫn/tệp.json` vào đúng lệnh. Chỉ chạy tiếp sau khi xử lý sự cố hạ tầng, luôn kiểm tra mã thoát trước thí nghiệm tiếp theo. JSON lưu các lần thiết lập bị gián đoạn trong `setup_interruptions`. Các lượt dừng giữa chừng vẫn có bản ghi trong `runs`; chỉ lượt hoàn tất dùng để tính thời gian trung bình và SD mẫu.

Ở F, sau 60 giây kể từ khi khởi chạy driver, script chờ stage của joiner hoặc ghi Parquet bảng giờ rồi dừng worker 3. `reexecuted_partition_attempts` đếm các lần kết thúc task sau lần đầu trên cùng cặp stage ID và chỉ số partition, kể cả khi Spark chạy lại stage. `retried_task_attempts` đếm riêng các lần có số thứ tự attempt lớn hơn 0. Thời gian dừng thực tế nằm trong `fault.seconds`. Số lần cgroup dừng tiến trình nằm trong `oom_kill`, kể cả khi ứng dụng kết thúc thành công.
