"""Khai báo cấu hình dùng chung cho các bước xử lý."""

from dataclasses import dataclass
from pathlib import Path
from typing import Optional


@dataclass(frozen=True)
class PipelineConfig:
    """Lưu cấu hình bất biến cho một lần chạy Spark.

    Attributes:
        raw_geos_dir: Thư mục chứa dữ liệu PM2.5 của GEOS-CF.
        raw_era5_dir: Thư mục chứa dữ liệu khí tượng ERA5.
        vn_mask_path: Đường dẫn đến mặt nạ lưới dạng CSV.
        clean_dir: Nơi ghi bảng giờ, bảng đợt và báo cáo kiểm toán.
        months: Các tháng dạng YYYY-MM. Giá trị None chọn toàn bộ dữ liệu.
        episode_threshold_ugm3: Nồng độ PM2.5 tối thiểu của một giờ trong đợt (µg/m³).
        episode_min_hours: Số giờ liên tiếp tối thiểu để ghi nhận một đợt.
        pm25_sentinel_cutoff: Loại các giá trị PM2.5 từ ngưỡng này trở lên.
        app_name: Tên ứng dụng hiển thị trên Spark UI.
        spark_master: Địa chỉ Spark Master hoặc chế độ chạy cục bộ.
        shuffle_partitions: Số phân vùng shuffle ban đầu trước khi Spark tối ưu.
    """

    raw_geos_dir: Path | str = Path("docs/data/raw/geos_cf")
    raw_era5_dir: Path | str = Path("docs/data/raw/era5")
    vn_mask_path: Path | str = Path("docs/data/reference/vn_grid_mask.csv")
    clean_dir: Path | str = Path("docs/data/clean")

    months: Optional[tuple[str, ...]] = None

    episode_threshold_ugm3: float = 100.0
    episode_min_hours: int = 12

    pm25_sentinel_cutoff: float = 1.0e14

    app_name: str = "Vietnam-PM25-Weather-Storage-To-Processing"
    spark_master: str = "local[*]"
    shuffle_partitions: int = 16
