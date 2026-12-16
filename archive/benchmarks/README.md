# Phép đo cục bộ của Phụ lục C

Chạy bằng Bash trên Linux x86-64. Các phép đo dùng thông tin tiến trình Linux, systemd hoặc cgroup v2. Trên Windows, xem [hướng dẫn chạy thử bằng WSL2 và đọc kết quả bằng PowerShell](../../docs/windows.md). Phép đo RAM lịch sử cần Linux có bộ đếm cgroup của tiến trình và phiên systemd người dùng hoạt động.

Ba chương trình dưới đây lưu giao thức đo cũ. Chạy từ gốc một bản sao dự án có dữ liệu 2023-2025 riêng trong `docs/data/`. Các lệnh ghi vào `clean/metrics/` và có thể thay thế kết quả cũ. Phiên bản pipeline hiện tại đã được tối ưu, nên thời gian chạy lại có thể khác số liệu lịch sử.

- `run_scale_benchmark.py` đo các tải 1, 6 và 12 tháng, sau đó lấy lượt 36 tháng từ nhật ký có sẵn. Chương trình từ chối dữ liệu khác kỳ.
- `run_resource_benchmark.py` đo số luồng Spark local trên năm 2025.
- `run_repeat_memory_benchmarks.py` lặp phép đo và giới hạn RAM bằng systemd và cgroup v2 trên Linux. Dùng chung bộ đọc event log và chương trình Pandas trong `scripts/cluster/`.

```sh
uv run python archive/benchmarks/run_scale_benchmark.py
uv run python archive/benchmarks/run_resource_benchmark.py
uv run python archive/benchmarks/run_repeat_memory_benchmarks.py
```

## Đối chiếu Pandas theo UTC cho 72 tháng

Từ gốc dự án, chạy `uv run python archive/benchmarks/pandas_utc.py --check-only` để kiểm tra đường dẫn và quét mốc giờ GEOS-CF. Bỏ `--check-only` để đo lại, chuyển các bản ghi lệch tháng về đúng tháng UTC rồi so với `docs/data/clean/`. Lệnh in JSON ra màn hình và giữ nguyên nhật ký cũ trong `docs/data/archive/benchmark-logs/`.
