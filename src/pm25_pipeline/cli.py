"""Điều phối các bước xử lý dữ liệu và cung cấp giao diện dòng lệnh."""

import argparse
from contextlib import ExitStack
from dataclasses import asdict
import os
from pathlib import Path
import sys
import time
from typing import Any, Optional

from pyspark import StorageLevel
from pyspark.sql import SparkSession

from pm25_pipeline.config import PipelineConfig
from pm25_pipeline.episodes import detect_high_pm25_episodes
from pm25_pipeline.joiner import build_hourly_table
from pm25_pipeline.quality import collect_quality_metrics, write_quality_report
from pm25_pipeline.readers import read_raw_era5, read_raw_geos_cf, read_vn_grid_mask
from pm25_pipeline.storage import child
from pm25_pipeline.transforms import (
    apply_vietnam_mask,
    clean_pm25,
    clean_weather,
    prepare_vn_land_mask,
)


def create_spark_session(cfg: PipelineConfig) -> SparkSession:
    """Khởi tạo phiên Spark dùng múi giờ UTC và Apache Arrow.

    Cấu hình số phân vùng shuffle theo cfg và bật tối ưu truy vấn thích ứng.
    Biến môi trường PM25_DRIVER_MEMORY đặt dung lượng bộ nhớ cho driver.
    """
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName(cfg.app_name)
        .master(cfg.spark_master)
        .config("spark.driver.memory", os.environ.get("PM25_DRIVER_MEMORY", "4g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def run_pipeline(cfg: PipelineConfig, spark: Optional[SparkSession] = None) -> dict[str, Any]:
    """Tạo bảng theo giờ, xác định các đợt PM2.5 cao và kiểm toán kết quả.

    Args:
        cfg: Cấu hình nguồn dữ liệu, mặt nạ, kỳ xử lý và ngưỡng phát hiện đợt.
        spark: Phiên Spark có sẵn. Nếu bỏ qua, hàm tự tạo và dừng phiên
            khi kết thúc. Phiên được truyền vào vẫn mở và dùng múi giờ UTC.

    Returns:
        Từ điển chứa số liệu kiểm toán, thời gian từng bước và mã ứng dụng Spark.

    Raises:
        FileNotFoundError: Không tìm thấy tệp đầu vào phù hợp.
        ValueError: Cả hai nguồn đều không còn mốc giờ sau khi lọc.

    Notes:
        Hàm ghi đè bảng giờ và bảng đợt trong cfg.clean_dir, sau đó ghi
        báo cáo kiểm toán vào metrics/run_report.json.
    """
    owns_spark = spark is None
    if spark is None:
        spark = create_spark_session(cfg)
    else:
        spark.conf.set("spark.sql.session.timeZone", "UTC")

    def progress(step: int, label: str) -> None:
        print(f"[{step}/4] {label}", file=sys.stderr, flush=True)

    if spark.sparkContext.uiWebUrl and cfg.spark_master.startswith("local"):
        print(f"Spark UI: {spark.sparkContext.uiWebUrl}", file=sys.stderr, flush=True)

    timings: dict[str, float] = {}
    t_total = time.perf_counter()

    hourly_parquet_dir = child(cfg.clean_dir, "hourly_pm25_weather.parquet")
    episodes_parquet_dir = child(cfg.clean_dir, "high_pm25_episodes.parquet")
    episodes_csv_dir = child(cfg.clean_dir, "high_pm25_episodes_csv")

    vn_land_mask_df = None
    try:
        progress(1, "Chuẩn bị nguồn dữ liệu và mặt nạ lưới")
        t0 = time.perf_counter()
        raw_pm25_df = read_raw_geos_cf(spark, cfg.raw_geos_dir, cfg.months, include_metadata=False)
        raw_weather_df = read_raw_era5(spark, cfg.raw_era5_dir, cfg.months)
        vn_mask_df = read_vn_grid_mask(spark, cfg.vn_mask_path)
        vn_land_mask_df = prepare_vn_land_mask(vn_mask_df).cache()
        _ = vn_land_mask_df.count()
        timings["init_readers_and_mask"] = time.perf_counter() - t0

        progress(2, "Lọc, ghép và ghi bảng theo giờ")
        t0 = time.perf_counter()
        pm25_vn_raw = apply_vietnam_mask(raw_pm25_df, vn_land_mask_df)
        weather_vn_raw = apply_vietnam_mask(raw_weather_df, vn_land_mask_df)

        pm25_clean = clean_pm25(pm25_vn_raw, sentinel_cutoff=cfg.pm25_sentinel_cutoff)
        weather_clean = clean_weather(weather_vn_raw)

        with ExitStack() as clean_cache:
            for frame in (pm25_clean, weather_clean):
                frame.persist(StorageLevel.MEMORY_AND_DISK)
                clean_cache.callback(frame.unpersist)
            hourly_df = build_hourly_table(spark, pm25_clean, weather_clean, vn_land_mask_df)
            (
                hourly_df.repartition("year", "month")
                .write.mode("overwrite")
                .partitionBy("year", "month")
                .parquet(str(hourly_parquet_dir))
            )
        timings["clean_mask_join_and_write_hourly"] = time.perf_counter() - t0

        progress(3, "Xác định và ghi các đợt PM2.5 cao")
        # Đọc lại Parquet để tính đợt trên chính dữ liệu đã ghi.
        t0 = time.perf_counter()
        persisted_hourly_df = spark.read.parquet(str(hourly_parquet_dir))
        episodes_df = detect_high_pm25_episodes(
            persisted_hourly_df,
            threshold_ugm3=cfg.episode_threshold_ugm3,
            min_hours=cfg.episode_min_hours,
        )
        episodes_df.write.mode("overwrite").parquet(str(episodes_parquet_dir))
        persisted_episodes_df = spark.read.parquet(str(episodes_parquet_dir))
        (
            persisted_episodes_df.coalesce(1)
            .write.mode("overwrite")
            .option("header", True)
            .csv(str(episodes_csv_dir))
        )
        timings["detect_and_write_episodes"] = time.perf_counter() - t0

        progress(4, "Kiểm toán kết quả")
        t0 = time.perf_counter()
        cfg_serializable = {
            k: (str(v) if isinstance(v, Path) else list(v) if isinstance(v, tuple) else v)
            for k, v in asdict(cfg).items()
        }
        timings["total_processing_before_audit"] = time.perf_counter() - t_total
        metrics = collect_quality_metrics(
            raw_pm25_df=raw_pm25_df,
            raw_weather_df=raw_weather_df,
            hourly_df=persisted_hourly_df,
            episodes_df=persisted_episodes_df,
            sentinel_cutoff=cfg.pm25_sentinel_cutoff,
            stage_timings_sec=timings,
            config_dict=cfg_serializable,
        )
        metrics["timings_sec"]["quality_audit"] = round(time.perf_counter() - t0, 3)
        metrics["timings_sec"]["total_pipeline"] = round(time.perf_counter() - t_total, 3)
        metrics["spark_application_id"] = spark.sparkContext.applicationId
        write_quality_report(metrics, child(cfg.clean_dir, "metrics", "run_report.json"))

        return metrics
    finally:
        if vn_land_mask_df is not None:
            vn_land_mask_df.unpersist()
        if owns_spark and spark is not None:
            spark.stop()


def parse_args() -> PipelineConfig:
    """Đọc tham số dòng lệnh và trả về cấu hình xử lý.

    Khi được chỉ định, --input-root thay thế các đường dẫn đầu vào riêng
    và --output-root thay thế --clean-dir.
    """
    parser = argparse.ArgumentParser(
        description="Run the Storage -> Processing PySpark job on Vietnam PM2.5 + ERA5 raw data."
    )
    parser.add_argument("--raw-geos-dir", type=Path, default=Path("docs/data/raw/geos_cf"))
    parser.add_argument("--raw-era5-dir", type=Path, default=Path("docs/data/raw/era5"))
    parser.add_argument("--vn-mask-path", type=Path, default=Path("docs/data/reference/vn_grid_mask.csv"))
    parser.add_argument("--clean-dir", type=Path, default=Path("docs/data/clean"))
    parser.add_argument(
        "--months",
        nargs="*",
        default=None,
        help="Optional YYYY-MM filter(s), e.g. --months 2025-01. Omit to process all months.",
    )
    parser.add_argument("--threshold", type=float, default=100.0, help="PM2.5 threshold in ug/m3.")
    parser.add_argument("--min-hours", type=int, default=12, help="Minimum consecutive hours for an episode.")
    parser.add_argument("--spark-master", default=PipelineConfig.spark_master, help="Spark master, e.g. local[4].")
    parser.add_argument("--shuffle-partitions", type=int, default=PipelineConfig.shuffle_partitions)
    parser.add_argument("--input-root", help="Dataset root with raw/ and reference/ (local path or s3://bucket)")
    parser.add_argument("--output-root", help="Clean output directory or s3a://bucket/prefix")
    args = parser.parse_args()
    if args.input_root:
        root = args.input_root if args.input_root.startswith("s3://") else Path(args.input_root)
        args.raw_geos_dir = child(root, "raw", "geos_cf")
        args.raw_era5_dir = child(root, "raw", "era5")
        args.vn_mask_path = child(root, "reference", "vn_grid_mask.csv")
    if args.output_root:
        args.clean_dir = args.output_root if args.output_root.startswith("s3a://") else Path(args.output_root)

    return PipelineConfig(
        raw_geos_dir=args.raw_geos_dir,
        raw_era5_dir=args.raw_era5_dir,
        vn_mask_path=args.vn_mask_path,
        clean_dir=args.clean_dir,
        months=tuple(args.months) if args.months else None,
        episode_threshold_ugm3=args.threshold,
        episode_min_hours=args.min_hours,
        spark_master=args.spark_master,
        shuffle_partitions=args.shuffle_partitions,
    )


def main() -> None:
    """Chạy quy trình từ dòng lệnh và in kết quả kiểm toán tóm tắt."""
    cfg = parse_args()
    print("Đang khởi động Spark...", file=sys.stderr, flush=True)
    metrics = run_pipeline(cfg)
    print(f"Output: {cfg.clean_dir}")
    print("=== PIPELINE COMPLETED SUCCESSFULLY ===")
    print(f"Raw PM2.5 rows      : {metrics['raw_input']['pm25_raw_rows']:,}")
    print(f"Raw ERA5 rows       : {metrics['raw_input']['weather_raw_rows']:,}")
    print(f"Vietnam grid cells  : {metrics['clean_hourly']['vn_grid_cells']} ({metrics['clean_hourly']['vn_provinces']} provinces)")
    print(f"Clean hourly rows   : {metrics['clean_hourly']['spine_rows']:,} (coverage={metrics['clean_hourly']['pm25_coverage_pct']}%)")
    print(f"Detected episodes   : {metrics['episodes']['episode_count']:,} (max duration={metrics['episodes']['max_duration_hours']}h)")
    print(f"Total runtime (sec) : {metrics['timings_sec']['total_pipeline']}s")


if __name__ == "__main__":
    main()
